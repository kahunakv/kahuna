
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace Kahuna.Client.Communication;

/// <summary>
/// The endpoints a client was given, and which of them failed a short time ago. A request avoids an endpoint in its
/// cooldown while another endpoint is available. The state is advisory: an endpoint in its cooldown is still used when
/// every other one failed too.
/// </summary>
internal sealed class ClientEndpoints
{
    private readonly string[] urls;

    // The monotonic time at which the cooldown of each endpoint ends. Zero: the endpoint did not fail.
    private readonly long[] cooldownEnds;

    private readonly long cooldownMs;

    // The end of the last cooldown. A request on a cluster with no recent failure compares it once and searches nothing.
    private long lastCooldownEnd;

    public ClientEndpoints(string[] urls, TimeSpan cooldown)
    {
        this.urls = urls;
        cooldownEnds = new long[urls.Length];
        cooldownMs = (long)cooldown.TotalMilliseconds;
    }

    public int Count => urls.Length;

    /// <summary>
    /// The endpoint to send a request to: <paramref name="url"/>, or another one while <paramref name="url"/> is in its
    /// cooldown. An endpoint outside the configured list is returned unchanged.
    /// </summary>
    public string Prefer(string url)
    {
        if (Environment.TickCount64 >= Volatile.Read(ref lastCooldownEnd))
            return url;

        int index = IndexOf(url);

        return index < 0 || !InCooldown(index) ? url : Next(url);
    }

    /// <summary>
    /// The endpoint after <paramref name="url"/>, without the ones in their cooldown when that leaves any. With one
    /// endpoint it is the same endpoint.
    /// </summary>
    public string Next(string url)
    {
        int index = IndexOf(url);

        for (int i = 1; i <= urls.Length; i++)
        {
            int candidate = (index + i) % urls.Length;

            if (candidate == index)
                continue;

            if (!InCooldown(candidate))
                return urls[candidate];
        }

        return urls[(index + 1) % urls.Length];
    }

    public void ReportFailure(string url)
    {
        int index = IndexOf(url);

        if (index < 0)
            return;

        long end = Environment.TickCount64 + cooldownMs;

        Volatile.Write(ref cooldownEnds[index], end);
        Volatile.Write(ref lastCooldownEnd, end);
    }

    private bool InCooldown(int index) => Environment.TickCount64 < Volatile.Read(ref cooldownEnds[index]);

    private int IndexOf(string url)
    {
        for (int i = 0; i < urls.Length; i++)
        {
            if (string.Equals(urls[i], url, StringComparison.Ordinal))
                return i;
        }

        return -1;
    }
}
