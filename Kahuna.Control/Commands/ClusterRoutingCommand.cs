using System.Text.Json;
using Kahuna.Client;
using Kahuna.Shared.Communication.Rest;
using Spectre.Console;

namespace Kahuna.Control.Commands;

/// <summary>
/// Prints the routing metadata a node publishes to clients: the node it believes leads each data
/// partition, and how each key space maps onto those partitions.
/// </summary>
public static class ClusterRoutingCommand
{
    public static async Task Execute(KahunaClient connection, string? keySpace, string? node, string? format)
    {
        KahunaRoutingMetadataResponse routing = await connection.GetRoutingMetadata(keySpace, node);

        if (format == "json")
        {
            Console.WriteLine(JsonSerializer.Serialize(routing, KahunaJsonContext.Default.KahunaRoutingMetadataResponse));
            return;
        }

        AnsiConsole.MarkupLine(
            "Node [cyan]{0}[/] {1}  Hash pool [cyan]{2}[/] partition(s)\n",
            Markup.Escape(routing.LocalEndpoint),
            routing.Initialized ? "[green]initialized[/]" : "[yellow]not initialized (the map may be incomplete)[/]",
            routing.HashPoolSize);

        if (!routing.Coherent)
            AnsiConsole.MarkupLine("[yellow]The range map changed during the read, so the key spaces may be inconsistent. Run the command again.[/]\n");

        Dictionary<int, string> leaders = new(routing.Leaders.Count);

        Table leaderTable = new();
        leaderTable.AddColumn("Partition");
        leaderTable.AddColumn("Leader");

        foreach (KahunaPartitionLeaderResponse leader in routing.Leaders)
        {
            string markup = LeaderMarkup(leader.Endpoint);

            leaders[leader.PartitionId] = markup;
            leaderTable.AddRow(leader.PartitionId.ToString(), markup);
        }

        AnsiConsole.Write(leaderTable);
        AnsiConsole.WriteLine();

        if (routing.KeySpaces.Count == 0)
            return;

        Table spaceTable = new();
        spaceTable.AddColumn("Key space");
        spaceTable.AddColumn("Routing mode");
        spaceTable.AddColumn("Start key");
        spaceTable.AddColumn("End key");
        spaceTable.AddColumn("Partition");
        spaceTable.AddColumn("Leader");

        foreach (KahunaRoutingKeySpaceResponse space in routing.KeySpaces)
        {
            string name = Markup.Escape(space.KeySpace);
            string mode = Markup.Escape(space.RoutingMode);

            // A hash-routed space has no ranges, and neither has a registered space that is not seeded.
            if (space.Ranges.Count == 0)
            {
                spaceTable.AddRow(name, mode, "[grey]-[/]", "[grey]-[/]", "[grey]-[/]", "[grey]-[/]");
                continue;
            }

            foreach (KahunaRoutingRangeResponse range in space.Ranges)
                spaceTable.AddRow(
                    name,
                    mode,
                    range.StartKey is null ? "[grey]-inf[/]" : Markup.Escape(range.StartKey),
                    range.EndKey is null ? "[grey]+inf[/]" : Markup.Escape(range.EndKey),
                    range.PartitionId.ToString(),
                    leaders.TryGetValue(range.PartitionId, out string? markup) ? markup : LeaderMarkup(""));
        }

        AnsiConsole.Write(spaceTable);
        AnsiConsole.WriteLine();
    }

    /// <summary>An empty endpoint means the answering node knows no leader for the partition.</summary>
    private static string LeaderMarkup(string endpoint) =>
        endpoint.Length == 0 ? "[yellow]unknown[/]" : Markup.Escape(endpoint);
}
