using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net.Http;
using System.Reflection.Metadata.Ecma335;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using NUnit.Framework;

namespace YBNpgsql.Tests;

public class YBTestUtils
{
    static readonly string YbdbPath = Environment.GetEnvironmentVariable("YBDB_PATH")
        ?? throw new ArgumentException("YBDB_PATH not initialized");

    // ENABLE_CM=true (the ecosystem Jenkins job's default) runs every cluster these tests start
    // with YSQL Connection Manager, and counts its worker connections instead of backends.
    protected static readonly bool EnableCm =
        string.Equals(Environment.GetEnvironmentVariable("ENABLE_CM"), "true", StringComparison.OrdinalIgnoreCase);
    const string CmTserverFlags = "enable_ysql_conn_mgr=true,allowed_preview_flags_csv=enable_ysql_conn_mgr";

    // yb-ctl does not keep a node's flags, so every command that starts a tserver needs them.
    static readonly Regex StartsTserver = new(@"yb-ctl\b.*\b(create|start|add_node|start_node|restart_node|restart)\b");
    static readonly Regex TserverFlags = new(@"--tserver_flags(\s+|=)(""[^""]*|[^\s""]+)");

    static string WithCm(string argument)
    {
        if (!EnableCm || !StartsTserver.IsMatch(argument))
            return argument;
        if (TserverFlags.IsMatch(argument))
            return TserverFlags.Replace(argument, m => m.Value + "," + CmTserverFlags, 1);
        return argument.TrimEnd() + " --tserver_flags " + CmTserverFlags;
    }

    // Behind Connection Manager a connection gets a backend (the worker connection
    // VerifyOn counts) only when it runs a statement; as superuser it then keeps it.
    protected static void UseOnCm(NpgsqlConnection conn)
    {
        if (!EnableCm)
            return;
        using var cmd = new NpgsqlCommand("SELECT 1", conn);
        cmd.ExecuteScalar();
    }

    public void ExecuteShellCommand(string argument, string message)
    {
        var arguments = YbdbPath + WithCm(argument);
        Process? process = null;
        try
        {
            var startInfo = new ProcessStartInfo()
            {
                FileName = "/bin/bash",
                Arguments = " -c \"" + arguments + " \"",
                CreateNoWindow = true,
                RedirectStandardOutput = true,
                RedirectStandardInput = true,
                RedirectStandardError = true,
            };
            process = new Process() { StartInfo = startInfo };
            Console.WriteLine("Executing command to " + message);
            process.Start();

            var error = process.StandardError.ReadToEnd();
            process.WaitForExit();
            var output = process.StandardOutput.ReadToEnd();
            process.WaitForExit();

            Console.WriteLine("Output:" + output);
            if (!string.IsNullOrWhiteSpace(error))
                Console.WriteLine("Error:" + error);
        }
        catch (Exception ex)
        {
            Console.WriteLine("Exception caught in process: {0}", ex);
            throw;
        }
        finally
        {
            process?.Close();
            process?.Dispose();
        }
    }

    protected static async Task VerifyOn(string server, int ExpectedCount)
    {
        var url = string.Format("http://{0}:{1}/rpcz", server, 13000);
        var client = new HttpClient();
        try
        {
            var response = await client.GetAsync(url);
            response.EnsureSuccessStatusCode();
            var responseBody = await response.Content.ReadAsStringAsync();
            var count = responseBody.Split(EnableCm ? "yb-conn-mgr worker connection" : "client backend");
            Console.WriteLine(server + ":" + (count.Length - 1));
            Assert.That(count.Length - 1, Is.EqualTo(ExpectedCount));

            // Verify Local

           VerifyLocal(server, ExpectedCount);

        }
        catch (HttpRequestException e)
        {
            Console.WriteLine(e.Message);
        }
    }

    protected static void VerifyLocal(string server, int ExpectedCount)
    {
        Console.WriteLine("Client side verification:");

        var recorded = ClusterAwareDataSource.GetLoad(server);
        Console.WriteLine(server + ":" + recorded);
        Assert.That(recorded, Is.EqualTo(ExpectedCount));

    }
}
