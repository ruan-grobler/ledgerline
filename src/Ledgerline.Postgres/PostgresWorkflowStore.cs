using System.Text.Json;
using Ledgerline.Hosting;
using Ledgerline.Storage;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using NpgsqlTypes;

namespace Ledgerline.Postgres;

/// <summary>
/// Production store on PostgreSQL. Leases use <c>FOR UPDATE SKIP LOCKED</c> so workers never block each other,
/// and every append is one transaction guarded by the run's version and lease owner.
/// </summary>
public sealed class PostgresWorkflowStore(NpgsqlDataSource dataSource, string schema = "ledgerline") : IWorkflowStore
{
    // jsonb reorders keys, so the "kind" discriminator may not come first when events are read back.
    private static readonly JsonSerializerOptions EventJson = new(JsonSerializerDefaults.Web) { AllowOutOfOrderMetadataProperties = true };

    private readonly string _s = QuoteIdentifier(schema);

    /// <summary>Creates the schema and tables if they do not exist. Safe to call on every start.</summary>
    public async Task MigrateAsync(CancellationToken cancellationToken = default)
    {
        var sql = $"""
            CREATE SCHEMA IF NOT EXISTS {_s};

            CREATE TABLE IF NOT EXISTS {_s}.runs (
                id              uuid PRIMARY KEY,
                workflow        text        NOT NULL,
                idempotency_key text,
                status          text        NOT NULL,
                version         int         NOT NULL,
                input           jsonb       NOT NULL,
                output          jsonb,
                error           text,
                wake_at         timestamptz,
                awaiting_signal text,
                lease_owner     text,
                lease_until     timestamptz,
                created_at      timestamptz NOT NULL,
                completed_at    timestamptz,
                CONSTRAINT runs_idempotency UNIQUE (workflow, idempotency_key)
            );
            CREATE INDEX IF NOT EXISTS runs_due ON {_s}.runs (coalesce(wake_at, created_at)) WHERE status IN ('Pending', 'Suspended');

            CREATE TABLE IF NOT EXISTS {_s}.journal (
                run_id uuid  NOT NULL REFERENCES {_s}.runs (id) ON DELETE CASCADE,
                seq    int   NOT NULL,
                event  jsonb NOT NULL,
                PRIMARY KEY (run_id, seq)
            );

            CREATE TABLE IF NOT EXISTS {_s}.signals (
                id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                run_id      uuid        NOT NULL REFERENCES {_s}.runs (id) ON DELETE CASCADE,
                name        text        NOT NULL,
                payload     jsonb       NOT NULL,
                received_at timestamptz NOT NULL,
                consumed    boolean     NOT NULL DEFAULT false
            );
            CREATE INDEX IF NOT EXISTS signals_open ON {_s}.signals (run_id, name) WHERE NOT consumed;

            CREATE TABLE IF NOT EXISTS {_s}.outbox (
                id            text PRIMARY KEY,
                run_id        uuid        NOT NULL,
                type          text        NOT NULL,
                payload       jsonb       NOT NULL,
                created_at    timestamptz NOT NULL,
                available_at  timestamptz NOT NULL,
                attempts      int         NOT NULL DEFAULT 0,
                lease_owner   text,
                lease_until   timestamptz,
                dispatched_at timestamptz,
                dead          boolean     NOT NULL DEFAULT false,
                last_error    text
            );
            CREATE INDEX IF NOT EXISTS outbox_due ON {_s}.outbox (available_at) WHERE dispatched_at IS NULL AND NOT dead;

            CREATE TABLE IF NOT EXISTS {_s}.impact (
                run_id        uuid PRIMARY KEY,
                workflow      text             NOT NULL,
                minutes_saved double precision NOT NULL,
                completed_at  timestamptz      NOT NULL
            );
            """;
        await using var command = dataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task<StartResult> CreateRunAsync(NewRun run, CancellationToken cancellationToken = default)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var tx = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

        await using (var insert = new NpgsqlCommand(
            $"""
            INSERT INTO {_s}.runs (id, workflow, idempotency_key, status, version, input, created_at)
            VALUES (@id, @workflow, @key, 'Pending', 1, @input, @at)
            ON CONFLICT (workflow, idempotency_key) DO NOTHING
            """,
            connection,
            tx))
        {
            insert.Parameters.AddWithValue("id", run.RunId);
            insert.Parameters.AddWithValue("workflow", run.Workflow);
            insert.Parameters.AddWithValue("key", (object?)run.IdempotencyKey ?? DBNull.Value);
            insert.Parameters.Add(Jsonb("input", run.Input));
            insert.Parameters.AddWithValue("at", run.CreatedAt);
            if (await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 0)
            {
                await using var find = new NpgsqlCommand($"SELECT id FROM {_s}.runs WHERE workflow = @workflow AND idempotency_key = @key", connection, tx);
                find.Parameters.AddWithValue("workflow", run.Workflow);
                find.Parameters.AddWithValue("key", run.IdempotencyKey!);
                var existing = (Guid)(await find.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
                await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
                return new StartResult(existing, Created: false);
            }
        }

        await InsertEventsAsync(connection, run.RunId, 0, [new RunStarted(run.Workflow, run.Input, run.CreatedAt)], cancellationToken).ConfigureAwait(false);
        await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
        return new StartResult(run.RunId, Created: true);
    }

    public async Task<RunSnapshot?> GetRunAsync(Guid runId, CancellationToken cancellationToken = default)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var batch = new NpgsqlBatch(connection)
        {
            BatchCommands =
            {
                new NpgsqlBatchCommand($"SELECT workflow, status, version, input, output, error, created_at, completed_at, wake_at, awaiting_signal FROM {_s}.runs WHERE id = @id"),
                new NpgsqlBatchCommand($"SELECT event FROM {_s}.journal WHERE run_id = @id ORDER BY seq"),
                new NpgsqlBatchCommand($"SELECT id, name, payload, received_at FROM {_s}.signals WHERE run_id = @id AND NOT consumed ORDER BY id"),
            },
        };
        foreach (NpgsqlBatchCommand command in batch.BatchCommands)
        {
            command.Parameters.AddWithValue("id", runId);
        }

        await using var reader = await batch.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        var workflow = reader.GetString(0);
        var status = Enum.Parse<RunStatus>(reader.GetString(1));
        var version = reader.GetInt32(2);
        var input = ReadJson(reader, 3)!.Value;
        var output = ReadJson(reader, 4);
        var error = reader.IsDBNull(5) ? null : reader.GetString(5);
        var createdAt = reader.GetFieldValue<DateTimeOffset>(6);
        DateTimeOffset? completedAt = reader.IsDBNull(7) ? null : reader.GetFieldValue<DateTimeOffset>(7);
        DateTimeOffset? wakeAt = reader.IsDBNull(8) ? null : reader.GetFieldValue<DateTimeOffset>(8);
        var awaiting = reader.IsDBNull(9) ? null : reader.GetString(9);

        await reader.NextResultAsync(cancellationToken).ConfigureAwait(false);
        var journal = new List<JournalEvent>();
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            journal.Add(JsonSerializer.Deserialize<JournalEvent>(reader.GetString(0), EventJson)!);
        }

        await reader.NextResultAsync(cancellationToken).ConfigureAwait(false);
        var signals = new List<PendingSignal>();
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            signals.Add(new PendingSignal(reader.GetInt64(0), reader.GetString(1), ReadJson(reader, 2)!.Value, reader.GetFieldValue<DateTimeOffset>(3)));
        }

        return new RunSnapshot(runId, workflow, status, version, input, output, error, createdAt, completedAt, wakeAt, awaiting, journal, signals);
    }

    public async Task<IReadOnlyList<Guid>> LeaseDueRunsAsync(string workerId, int max, DateTimeOffset now, DateTimeOffset leaseUntil, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(
            $"""
            WITH due AS (
                SELECT id FROM {_s}.runs
                WHERE (status = 'Pending' OR (status = 'Suspended' AND wake_at <= @now))
                  AND (lease_until IS NULL OR lease_until < @now)
                ORDER BY coalesce(wake_at, created_at)
                LIMIT @max
                FOR UPDATE SKIP LOCKED
            )
            UPDATE {_s}.runs r SET lease_owner = @worker, lease_until = @until
            FROM due WHERE r.id = due.id
            RETURNING r.id
            """);
        command.Parameters.AddWithValue("now", now);
        command.Parameters.AddWithValue("max", max);
        command.Parameters.AddWithValue("worker", workerId);
        command.Parameters.AddWithValue("until", leaseUntil);

        var ids = new List<Guid>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            ids.Add(reader.GetGuid(0));
        }

        return ids;
    }

    public async Task<bool> RenewLeaseAsync(Guid runId, string workerId, DateTimeOffset now, DateTimeOffset leaseUntil, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(
            $"UPDATE {_s}.runs SET lease_until = @until WHERE id = @id AND lease_owner = @worker AND lease_until >= @now");
        command.Parameters.AddWithValue("id", runId);
        command.Parameters.AddWithValue("worker", workerId);
        command.Parameters.AddWithValue("now", now);
        command.Parameters.AddWithValue("until", leaseUntil);
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 1;
    }

    public async Task AppendAsync(AppendBatch batch, CancellationToken cancellationToken = default)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var tx = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var t = batch.Transition;

        // The version and lease checks are the whole concurrency story: one statement, one row lock.
        // If the run is about to suspend on a signal that is already waiting, it stays runnable instead.
        await using (var update = new NpgsqlCommand(
            $"""
            UPDATE {_s}.runs SET
                version         = version + @count,
                status          = CASE
                                    WHEN @status = 'Suspended' AND @awaiting IS NOT NULL AND EXISTS (
                                        SELECT 1 FROM {_s}.signals s
                                        WHERE s.run_id = @id AND s.name = @awaiting AND NOT s.consumed AND s.id <> ALL(@consumed))
                                    THEN 'Pending' ELSE @status END,
                wake_at         = @wake,
                awaiting_signal = @awaiting,
                lease_owner     = CASE WHEN @release THEN NULL ELSE lease_owner END,
                lease_until     = CASE WHEN @release THEN NULL ELSE @until END,
                output          = coalesce(@output, output),
                error           = coalesce(@error, error),
                completed_at    = CASE WHEN @status IN ('Completed', 'Failed') THEN @at ELSE completed_at END
            WHERE id = @id AND version = @expected AND lease_owner = @worker
            """,
            connection,
            tx))
        {
            update.Parameters.AddWithValue("id", batch.RunId);
            update.Parameters.AddWithValue("count", batch.Events.Count);
            update.Parameters.AddWithValue("status", t.Status.ToString());
            update.Parameters.Add(new NpgsqlParameter("awaiting", NpgsqlDbType.Text) { Value = (object?)t.AwaitingSignal ?? DBNull.Value });
            update.Parameters.Add(new NpgsqlParameter("consumed", NpgsqlDbType.Array | NpgsqlDbType.Bigint) { Value = batch.ConsumedSignals.ToArray() });
            update.Parameters.Add(new NpgsqlParameter("wake", NpgsqlDbType.TimestampTz) { Value = (object?)t.WakeAt ?? DBNull.Value });
            update.Parameters.AddWithValue("release", t.ReleasesLease);
            update.Parameters.Add(new NpgsqlParameter("until", NpgsqlDbType.TimestampTz) { Value = (object?)t.LeaseUntil ?? DBNull.Value });
            update.Parameters.Add(t.Output is { } output ? Jsonb("output", output) : new NpgsqlParameter("output", NpgsqlDbType.Jsonb) { Value = DBNull.Value });
            update.Parameters.Add(new NpgsqlParameter("error", NpgsqlDbType.Text) { Value = (object?)t.Error ?? DBNull.Value });
            update.Parameters.AddWithValue("at", batch.At);
            update.Parameters.AddWithValue("expected", batch.ExpectedVersion);
            update.Parameters.AddWithValue("worker", batch.WorkerId);

            if (await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 0)
            {
                throw new ConcurrencyException(batch.RunId, $"version {batch.ExpectedVersion} or lease for {batch.WorkerId} no longer holds");
            }
        }

        await InsertEventsAsync(connection, batch.RunId, batch.ExpectedVersion, batch.Events, cancellationToken).ConfigureAwait(false);

        if (batch.Outbox.Count > 0)
        {
            using var writer = new NpgsqlBatch(connection, tx);
            foreach (var message in batch.Outbox)
            {
                var command = new NpgsqlBatchCommand(
                    $"""
                    INSERT INTO {_s}.outbox (id, run_id, type, payload, created_at, available_at)
                    VALUES (@id, @run, @type, @payload, @at, @at) ON CONFLICT (id) DO NOTHING
                    """);
                command.Parameters.AddWithValue("id", message.Id);
                command.Parameters.AddWithValue("run", message.RunId);
                command.Parameters.AddWithValue("type", message.Type);
                command.Parameters.Add(Jsonb("payload", message.Payload));
                command.Parameters.AddWithValue("at", message.CreatedAt);
                writer.BatchCommands.Add(command);
            }

            await writer.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        if (batch.ConsumedSignals.Count > 0)
        {
            await using var consume = new NpgsqlCommand($"UPDATE {_s}.signals SET consumed = true WHERE id = ANY(@ids)", connection, tx);
            consume.Parameters.AddWithValue("ids", batch.ConsumedSignals.ToArray());
            await consume.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        if (t.Status == RunStatus.Completed)
        {
            await using var impact = new NpgsqlCommand(
                $"""
                INSERT INTO {_s}.impact (run_id, workflow, minutes_saved, completed_at)
                SELECT id, workflow, @minutes, @at FROM {_s}.runs WHERE id = @id
                ON CONFLICT (run_id) DO NOTHING
                """,
                connection,
                tx);
            impact.Parameters.AddWithValue("id", batch.RunId);
            impact.Parameters.AddWithValue("minutes", t.MinutesSaved ?? 0);
            impact.Parameters.AddWithValue("at", batch.At);
            await impact.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task<bool> SendSignalAsync(Guid runId, string name, JsonElement payload, DateTimeOffset receivedAt, CancellationToken cancellationToken = default)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var tx = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

        await using (var insert = new NpgsqlCommand(
            $"""
            INSERT INTO {_s}.signals (run_id, name, payload, received_at)
            SELECT id, @name, @payload, @at FROM {_s}.runs WHERE id = @id AND status NOT IN ('Completed', 'Failed')
            """,
            connection,
            tx))
        {
            insert.Parameters.AddWithValue("id", runId);
            insert.Parameters.AddWithValue("name", name);
            insert.Parameters.Add(Jsonb("payload", payload));
            insert.Parameters.AddWithValue("at", receivedAt);
            if (await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 0)
            {
                return false;
            }
        }

        // Takes the run's row lock, so it cannot interleave with an append that is suspending the run.
        await using (var wake = new NpgsqlCommand(
            $"UPDATE {_s}.runs SET status = 'Pending' WHERE id = @id AND status = 'Suspended' AND awaiting_signal = @name",
            connection,
            tx))
        {
            wake.Parameters.AddWithValue("id", runId);
            wake.Parameters.AddWithValue("name", name);
            await wake.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
        return true;
    }

    public async Task<IReadOnlyList<OutboxMessage>> LeaseOutboxAsync(string workerId, int max, DateTimeOffset now, DateTimeOffset leaseUntil, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(
            $"""
            WITH due AS (
                SELECT id FROM {_s}.outbox
                WHERE dispatched_at IS NULL AND NOT dead AND available_at <= @now
                  AND (lease_until IS NULL OR lease_until < @now)
                ORDER BY available_at
                LIMIT @max
                FOR UPDATE SKIP LOCKED
            )
            UPDATE {_s}.outbox o SET lease_owner = @worker, lease_until = @until, attempts = attempts + 1
            FROM due WHERE o.id = due.id
            RETURNING o.id, o.run_id, o.type, o.payload, o.created_at, o.attempts
            """);
        command.Parameters.AddWithValue("now", now);
        command.Parameters.AddWithValue("max", max);
        command.Parameters.AddWithValue("worker", workerId);
        command.Parameters.AddWithValue("until", leaseUntil);

        var messages = new List<OutboxMessage>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            messages.Add(new OutboxMessage(
                reader.GetString(0), reader.GetGuid(1), reader.GetString(2), ReadJson(reader, 3)!.Value, reader.GetFieldValue<DateTimeOffset>(4), reader.GetInt32(5)));
        }

        return messages;
    }

    public async Task CompleteOutboxAsync(string messageId, string workerId, DateTimeOffset dispatchedAt, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(
            $"UPDATE {_s}.outbox SET dispatched_at = @at, lease_owner = NULL, lease_until = NULL WHERE id = @id AND lease_owner = @worker");
        command.Parameters.AddWithValue("id", messageId);
        command.Parameters.AddWithValue("worker", workerId);
        command.Parameters.AddWithValue("at", dispatchedAt);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task FailOutboxAsync(string messageId, string workerId, string error, DateTimeOffset? retryAt, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(
            $"""
            UPDATE {_s}.outbox SET
                last_error = @error, lease_owner = NULL, lease_until = NULL,
                available_at = coalesce(@retry, available_at), dead = (@retry IS NULL)
            WHERE id = @id AND lease_owner = @worker
            """);
        command.Parameters.AddWithValue("id", messageId);
        command.Parameters.AddWithValue("worker", workerId);
        command.Parameters.AddWithValue("error", error);
        command.Parameters.Add(new NpgsqlParameter("retry", NpgsqlDbType.TimestampTz) { Value = (object?)retryAt ?? DBNull.Value });
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<ImpactSummary>> GetImpactAsync(DateTimeOffset? since = null, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(
            $"""
            SELECT workflow, count(*)::int, sum(minutes_saved) FROM {_s}.impact
            WHERE @since IS NULL OR completed_at >= @since
            GROUP BY workflow ORDER BY workflow COLLATE "C"
            """);
        command.Parameters.Add(new NpgsqlParameter("since", NpgsqlDbType.TimestampTz) { Value = (object?)since ?? DBNull.Value });
        var rows = new List<ImpactSummary>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            rows.Add(new ImpactSummary(reader.GetString(0), reader.GetInt32(1), reader.GetDouble(2)));
        }

        return rows;
    }

    public async Task<IReadOnlyList<RunCount>> GetRunCountsAsync(CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(
            $"SELECT workflow, status, count(*)::int FROM {_s}.runs GROUP BY workflow, status ORDER BY workflow COLLATE \"C\", status");
        var rows = new List<RunCount>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            rows.Add(new RunCount(reader.GetString(0), Enum.Parse<RunStatus>(reader.GetString(1)), reader.GetInt32(2)));
        }

        return rows;
    }

    public async Task<OutboxStats> GetOutboxStatsAsync(CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(
            $"""
            SELECT count(*) FILTER (WHERE dispatched_at IS NULL AND NOT dead)::int,
                   count(*) FILTER (WHERE dispatched_at IS NOT NULL)::int,
                   count(*) FILTER (WHERE dead)::int
            FROM {_s}.outbox
            """);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        return new OutboxStats(reader.GetInt32(0), reader.GetInt32(1), reader.GetInt32(2));
    }

    private async Task InsertEventsAsync(NpgsqlConnection connection, Guid runId, int firstSeq, IReadOnlyList<JournalEvent> events, CancellationToken cancellationToken)
    {
        if (events.Count == 0)
        {
            return;
        }

        // Binary COPY: one round trip however many events a commit carries.
        await using var importer = await connection.BeginBinaryImportAsync(
            $"COPY {_s}.journal (run_id, seq, event) FROM STDIN (FORMAT BINARY)", cancellationToken).ConfigureAwait(false);
        for (var i = 0; i < events.Count; i++)
        {
            await importer.StartRowAsync(cancellationToken).ConfigureAwait(false);
            await importer.WriteAsync(runId, NpgsqlDbType.Uuid, cancellationToken).ConfigureAwait(false);
            await importer.WriteAsync(firstSeq + i, NpgsqlDbType.Integer, cancellationToken).ConfigureAwait(false);
            await importer.WriteAsync(JsonSerializer.Serialize(events[i], EventJson), NpgsqlDbType.Jsonb, cancellationToken).ConfigureAwait(false);
        }

        await importer.CompleteAsync(cancellationToken).ConfigureAwait(false);
    }

    private static NpgsqlParameter Jsonb(string name, JsonElement value) =>
        new(name, NpgsqlDbType.Jsonb) { Value = value.GetRawText() };

    private static JsonElement? ReadJson(NpgsqlDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            return null;
        }

        using var document = JsonDocument.Parse(reader.GetString(ordinal));
        return document.RootElement.Clone();
    }

    private static string QuoteIdentifier(string identifier)
    {
        if (string.IsNullOrWhiteSpace(identifier) || !identifier.All(c => char.IsAsciiLetterOrDigit(c) || c == '_'))
        {
            throw new ArgumentException("Schema names may contain only letters, digits and underscores.", nameof(identifier));
        }

        return $"\"{identifier}\"";
    }
}

public static class PostgresBuilderExtensions
{
    /// <summary>Stores runs in PostgreSQL. Call <see cref="PostgresWorkflowStore.MigrateAsync"/> once at start-up.</summary>
    public static LedgerlineBuilder UsePostgres(this LedgerlineBuilder builder, string connectionString, string schema = "ledgerline")
    {
        builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));
        builder.Services.AddSingleton(sp => new PostgresWorkflowStore(sp.GetRequiredService<NpgsqlDataSource>(), schema));
        return builder.UseStore(sp => sp.GetRequiredService<PostgresWorkflowStore>());
    }
}
