using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using YBNpgsql.Internal;
using YBNpgsql.Util;

namespace YBNpgsql;

/// <summary>
///
/// </summary>
sealed class YBPoolingWrapperDataSource: PoolingDataSource
{
    static readonly object lockObject = new object();
    ConcurrentDictionary<NpgsqlConnectionStringBuilder, NpgsqlConnector?[]>  connStringToConnectorsMap = null!;
    ConcurrentDictionary<NpgsqlConnectionStringBuilder, NpgsqlConnector?[]>  connStringToIdleConnectorsMap = null!;

    internal YBPoolingWrapperDataSource(NpgsqlConnectionStringBuilder settings, NpgsqlDataSourceConfiguration dataSourceConfiguration) :
        base(settings, dataSourceConfiguration)
    {
        connStringToConnectorsMap = new ConcurrentDictionary<NpgsqlConnectionStringBuilder, NpgsqlConnector?[]>();
        connStringToIdleConnectorsMap = new ConcurrentDictionary<NpgsqlConnectionStringBuilder, NpgsqlConnector?[]>();

    }

    internal override async ValueTask<NpgsqlConnector?> OpenNewConnector(
        NpgsqlConnection conn, NpgsqlTimeout timeout, bool async, CancellationToken cancellationToken, NpgsqlConnectionStringBuilder originalConnString)
    {
        ConfiguredValueTaskAwaitable<NpgsqlConnector?> awaitableconnector;
        NpgsqlConnector? connector = null;
        lock (lockObject)
        {
            var originalConnStringCopy = originalConnString.Clone();
            /*
             * The connectors are created using the Settings initialized in the pool.
             * When connection strings are different, it will still use the first connection string which was initialized in the pool to create the connection.
             * So check if connection string is same as the original connection string
             * if not replace the host in the original conn string with the chosen host in the pool Settings
             */
            if (!Settings.Equals(originalConnStringCopy))
            {
                originalConnStringCopy.Host = Settings.Host;
                Settings = originalConnStringCopy;
            }
            // 1. Call base logic → this increments _numConnectors and populates Connectors[]
            awaitableconnector = base.OpenNewConnector(conn, timeout, async, cancellationToken).ConfigureAwait(false);
        }

        connector = await awaitableconnector;

        if (connector is not null)
        {
            lock (lockObject)
            {
                if (connStringToConnectorsMap.TryGetValue(originalConnString, out var list))
                {
                    for (var i = 0; i < MaxConnections; i++)
                        if (Interlocked.CompareExchange(ref list[i], connector, null) == null)
                            break;
                    connStringToConnectorsMap[originalConnString] = list;
                }
                else
                {
                    list = new NpgsqlConnector[MaxConnections];
                    for (var i = 0; i < MaxConnections; i++)
                        if (Interlocked.CompareExchange(ref list[i], connector, null) == null)
                            break;
                    connStringToConnectorsMap[originalConnString] = list;
                }
            }

        }

        return connector;
    }

    // A connector returned here is listed twice: in base's idle channel (which Get, Clear and pruning read) and in
    // connStringToIdleConnectorsMap (which TryGetIdleConnector below reads). Whichever path takes it first claims it
    // through NpgsqlConnector.IdleInPool in CheckIdleConnector; the entry left in the other structure is stale and is
    // skipped. Without that claim, Clear() (run by NpgsqlConnector.Break when a node goes down) or pruning closed
    // connectors that had already been handed out from the map, and the next use of their connection threw
    // "connection is in state Open but connector is in state Closed".
    internal override bool TryGetIdleConnector(NpgsqlConnectionStringBuilder originalConnString, [NotNullWhen(true)] out NpgsqlConnector? connector)
    {
        connector = null;

        if (!connStringToIdleConnectorsMap.TryGetValue(originalConnString, out var connectors))
            return false;

        lock (lockObject)
        {
            for (var i = 0; i < connectors.Length; i++)
            {
                var c = connectors[i];
                if (c is null || Interlocked.CompareExchange(ref connectors[i], null, c) != c)
                    continue;

                // False for a stale entry, or for a connector that broke or expired while idle (closed here).
                if (!CheckIdleConnector(c))
                    continue;

                connector = c;
                var rented = connStringToConnectorsMap.GetOrAdd(originalConnString, _ => new NpgsqlConnector?[MaxConnections]);
                for (var j = 0; j < MaxConnections; j++)
                    if (Interlocked.CompareExchange(ref rented[j], connector, null) == null)
                        break;
                return true;
            }
        }

        return false;
    }

    internal override void Return(NpgsqlConnector connector)
    {
        NpgsqlConnectionStringBuilder? connString = null;
        lock (lockObject)
        {
            foreach (var kv in connStringToConnectorsMap)
            {
                var rented = kv.Value;
                for (var i = 0; i < rented.Length; i++)
                {
                    if (ReferenceEquals(rented[i], connector) &&
                        Interlocked.CompareExchange(ref rented[i], null, connector) == connector)
                    {
                        connString = kv.Key;
                        break;
                    }
                }
                if (connString is not null)
                    break;
            }
        }

        // Either makes the connector idle (IdleInPool = 1, written to the idle channel) or closes it.
        base.Return(connector);

        if (connString is null || Volatile.Read(ref connector.IdleInPool) != 1)
            return;

        lock (lockObject)
        {
            var idle = connStringToIdleConnectorsMap.GetOrAdd(connString, _ => new NpgsqlConnector?[MaxConnections]);
            for (var j = 0; j < MaxConnections; j++)
                if (Interlocked.CompareExchange(ref idle[j], connector, null) == null)
                    break;
        }
    }
}
