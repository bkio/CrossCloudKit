// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using CrossCloudKit.Utilities.Common;

namespace CrossCloudKit.Memory.Basic;

/// <summary>
/// Cross-process critical section for one memory scope, in two layers:
/// <list type="number">
/// <item>An in-process gate (one <see cref="SemaphoreSlim"/> per OS mutex name, shared by every <see cref="MemoryServiceBasic"/>
/// instance in the process). In-process contenders <b>await</b> it, so a pool thread is never parked on an OS mutex just because
/// other tasks of the same process are inside the critical section.</item>
/// <item>The named OS mutex (<see cref="AutoMutex"/>), which only excludes other <i>processes</i> once the gate is held.
/// It is thread-affine: it must be acquired, used and released on one thread with no <c>await</c> in between.</item>
/// </list>
/// Rules for callers: (1) the gate may be awaited (<see cref="EnterAsync"/>), but <see cref="AcquireOsMutex"/> and everything up to
/// <see cref="Dispose"/> must be one synchronous region; (2) the critical section must never wait for another pool thread
/// (no <c>.Wait()</c> / <c>.Result</c>), because every other contender of the scope waits for this one.
/// </summary>
internal sealed class ScopeLock : IDisposable
{
    private sealed class Gate
    {
        public readonly SemaphoreSlim Semaphore = new(1, 1);
        public int References; // guarded by Gates
    }

    // Entries live only while somebody holds or waits for them, so the dictionary does not grow with the number of scopes ever used.
    private static readonly Dictionary<string, Gate> Gates = new(StringComparer.Ordinal);

    private readonly string _osMutexName;
    private Gate? _gate;
    private AutoMutex? _osMutex;

    private ScopeLock(string osMutexName, Gate gate)
    {
        _osMutexName = osMutexName;
        _gate = gate;
    }

    private static Gate Reference(string osMutexName)
    {
        lock (Gates)
        {
            if (!Gates.TryGetValue(osMutexName, out var gate))
                Gates[osMutexName] = gate = new Gate();
            gate.References++;
            return gate;
        }
    }

    private static void Unreference(string osMutexName, Gate gate)
    {
        lock (Gates)
        {
            if (--gate.References == 0)
                Gates.Remove(osMutexName);
        }
    }

    /// <summary>Waits for the in-process gate without blocking a thread. The OS mutex is NOT taken yet.</summary>
    public static async Task<ScopeLock> EnterAsync(string osMutexName, CancellationToken cancellationToken = default)
    {
        var gate = Reference(osMutexName);
        try
        {
            await gate.Semaphore.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            Unreference(osMutexName, gate);
            throw;
        }
        return new ScopeLock(osMutexName, gate);
    }

    /// <summary>Waits for the in-process gate on the calling thread (for synchronous callers). The OS mutex is NOT taken yet.</summary>
    public static ScopeLock Enter(string osMutexName)
    {
        var gate = Reference(osMutexName);
        try
        {
            gate.Semaphore.Wait();
        }
        catch
        {
            Unreference(osMutexName, gate);
            throw;
        }
        return new ScopeLock(osMutexName, gate);
    }

    /// <summary>
    /// Takes the named OS mutex on the calling thread. From here until <see cref="Dispose"/> there must be no <c>await</c>.
    /// Only other processes can make this wait, and only for the duration of their (synchronous) critical section.
    /// </summary>
    public void AcquireOsMutex()
    {
        _osMutex ??= new AutoMutex(_osMutexName);
    }

    /// <summary>Releases the OS mutex (on the thread that took it) and then the gate. Safe to call more than once.</summary>
    public void Dispose()
    {
        var osMutex = _osMutex;
        _osMutex = null;
        try
        {
            osMutex?.Dispose();
        }
        finally
        {
            var gate = _gate;
            _gate = null;
            if (gate != null)
            {
                gate.Semaphore.Release();
                Unreference(_osMutexName, gate);
            }
        }
    }
}
