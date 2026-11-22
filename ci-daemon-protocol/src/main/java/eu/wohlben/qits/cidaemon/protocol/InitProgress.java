package eu.wohlben.qits.cidaemon.protocol;

/**
 * {@code ci-daemon} → qits-ci (capability 4, qits-2539): the worktree is still being made, and this
 * is where it stands. Sent during setup — between {@link AckReceived} and {@link Initialized} or
 * {@link InitFailed} — and during a {@link Continue}'s re-fetch, at most every ~10 s, and only to a
 * host whose {@link Ack} announced capability 4 or above.
 *
 * <p><b>Why it exists.</b> The host used to give a lease a flat 120 s from dial to {@link
 * Initialized}, and between the two it heard nothing but a content-free {@link Heartbeat}. A mirror
 * 233 MiB behind on a ~300 KB/s target needs about thirteen minutes to fetch; the host gave up at
 * 120 s, ended the lease, the container died with the fetch's half-written pack, and every retry
 * started again from zero — a run that could never converge. A heartbeat proves the process is
 * alive, not that the setup is getting anywhere, so the host could neither wait longer safely nor
 * tell a slow fetch from a wedged one. This frame is what lets it do both: it treats <em>any
 * change</em> of {@code (phase, bytes)} as progress and keeps waiting, up to a total cap of its
 * own, for as long as the snapshots keep moving.
 *
 * <p><b>{@code bytes} is a snapshot, not a counter.</b> It is how many bytes of not-yet-finished
 * pack data sit in the mirror(s) being written at the moment of sampling — git's {@code
 * tmp_pack_*} files and {@code objects/incoming-*} quarantines — measured on disk, never parsed out
 * of git's output. It grows while a pack streams in and <em>drops</em> when one completes and is
 * renamed into place, so a host must not read it as monotonic, and it is no total: nobody knows a
 * fetch's size in advance. It may also stay at 0 for a minute at the start of a large fetch, while
 * the git host prepares the pack before its first byte; the phase still says where the time goes.
 *
 * <p>{@code phase} {@link Phase#LOCK_WAIT} measures the same mirror on purpose: another container
 * on the target holding the mirror's lock is normally fetching it, and the pack it is writing is
 * visible on the shared cache — so waiting behind a fetch that moves is reported as progress, and
 * waiting behind a wedged one is not.
 *
 * <p>Advisory to the host and never held: a snapshot that misses its socket during an outage is
 * dropped rather than replayed, because by the time the socket is back it describes the past.
 */
public record InitProgress(Phase phase, long bytes) implements CiDaemonMessage {

  /**
   * Where the setup is, in the order {@code MirrorWorktree} walks it. A host compares snapshots and
   * does not branch on the value, but it is an enum rather than free text so a new step arrives as
   * a new constant with a capability bump — the {@link InitFailed.Reason} shape.
   */
  public enum Phase {
    /** Waiting for the mirror's lock, which another lease on the target holds. */
    LOCK_WAIT,

    /** {@code git clone --mirror}: the target's first run of the repository. */
    MIRROR_CLONE,

    /** {@code git fetch} into the existing mirror — every later run, and a Continue's re-fetch. */
    MIRROR_FETCH,

    /** Expiring stale entries, {@code worktree add}, submodule init and sync, or a checkout. */
    WORKTREE,

    /** The submodules' own mirrors and their {@code submodule update}s. */
    SUBMODULES
  }
}
