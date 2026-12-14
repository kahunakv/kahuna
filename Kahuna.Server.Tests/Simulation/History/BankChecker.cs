namespace Kahuna.Server.Tests.Simulation.History;

/// <summary>A read of every account in one transaction. A missing account counts as 0.</summary>
internal sealed record BankRead(int Id, IReadOnlyDictionary<string, long> Balances, OpOutcome Outcome);

/// <summary>
/// A transfer of <see cref="Amount"/> from one account to another, through the node <see cref="Process"/>.
/// <see cref="Invoke"/> and <see cref="Complete"/> are positions on one clock that every client shares.
/// </summary>
internal sealed record BankTransfer(int Id, int Process, string From, string To, long Amount, long Invoke, long Complete, OpOutcome Outcome);

/// <summary>
/// Checks a bank history: transfers move money between accounts and never create or destroy it, so every read of
/// all the accounts in one transaction sees the starting total. With <c>nonNegative</c> on, no balance is below 0.
/// </summary>
internal static class BankChecker
{
    public const string Name = "bank";

    public static HistoryCheckResult Check(IReadOnlyList<BankRead> reads, IReadOnlyList<string> accounts, long total, bool nonNegative = true)
    {
        List<string> anomalies = [];

        foreach (BankRead read in reads.Where(r => r.Outcome == OpOutcome.Ok))
        {
            long sum = 0;

            foreach (string account in accounts)
            {
                long balance = read.Balances.GetValueOrDefault(account);
                sum += balance;

                if (nonNegative && balance < 0)
                    anomalies.Add($"read {read.Id} saw account '{account}' at {balance}");
            }

            if (sum != total)
                anomalies.Add($"read {read.Id} saw a total of {sum}, not {total}: {string.Join(", ", accounts.Select(a => $"{a}={read.Balances.GetValueOrDefault(a)}"))}");
        }

        return new HistoryCheckResult(Name, anomalies);
    }
}
