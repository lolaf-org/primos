/*
 * Copyright © 2026 Lolaf.org
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.lolaf.primos;

import java.util.Optional;
import java.util.OptionalLong;

/**
 * One application instance's membership of a cluster: it starts, joins, and can answer
 * <em>am I the leader?</em> at any moment.
 *
 * <p>Leader election only. There is no replicated log and no state machine: your application
 * keeps its own state, and primos only tells it who is currently in charge.
 *
 * <p><strong>Using it safely.</strong> There is always a window in which this node believes it
 * leads and does not: leadership can be lost at any instant and the news travels no faster than
 * the network. That window is inherent to leader election, and it is bounded but not closed by a
 * leader standing down when it stops hearing from a majority. So {@link #role()} alone is not a
 * sufficient guard for an external side effect. Read {@link #roleAndTerm()}, pass the term to
 * whatever system the work touches, and have that system reject anything carrying a term lower
 * than the highest it has seen.
 *
 * <p>A node runs exactly one thread, and it is a daemon thread, so it never holds a JVM open.
 */
public interface PrimosNode extends AutoCloseable {

    /**
     * Starts building a node.
     */
    static PrimosNodeBuilder builder() {
        return new PrimosNodeBuilder();
    }

    /**
     * Binds the socket, reads back the persisted term and vote, and starts the node thread.
     *
     * <p>Returns once the node is running, <em>not</em> once a leader exists: the node returns as a
     * follower, and an election takes at least one election timeout.
     *
     * <p><strong>Idempotent</strong>, for the same reason {@link #stop()} is: both end up in
     * lifecycle callbacks and shutdown hooks, where a caller cannot always know what has already
     * happened, and where throwing turns an ordering it could not control into a failure.
     *
     * <p>A node that was stopped starts again, rejoining the cluster with the term and vote it left
     * with. A node that reached {@link Role#FAILED} does not: it stopped because something it
     * depends on is broken, so restart the process.
     *
     * @throws org.lolaf.primos.store.StateStoreException if the persisted term and vote cannot be read. The node is
     *         left stopped and may be started again once the state is repaired.
     */
    void start();

    /**
     * Stops the node thread, closes the socket and flushes state, blocking until that is done.
     *
     * <p>Idempotent, because this ends up in shutdown hooks and container teardown. It is not
     * terminal: {@link #start()} rejoins the cluster.
     */
    void stop();

    /**
     * Calls {@link #stop()}, so a node can be used in try-with-resources.
     */
    @Override
    default void close() {
        stop();
    }

    /**
     * This node's current role, as a volatile read cheap enough for an application hot path.
     *
     * <p>See the class javadoc before guarding anything external on this.
     */
    Role role();

    /**
     * The role and the term it is held in, read together so the fencing token cannot be lost.
     */
    RoleAndTerm roleAndTerm();

    /**
     * Who is currently leading, if anyone is known to be. Empty during an election and once the
     * leader has been silent for the minimum election timeout, which are real and common states
     * rather than errors.
     *
     * <p>A {@link Leader} rather than a bare id, so that a follower asking where to forward work
     * is answered rather than pointed at a lookup, and so that this node holding leadership is
     * distinguishable from nobody holding it. See {@link Leader}.
     */
    Optional<Leader> leader();

    /**
     * Tells every node that this leader's own data changed, so each can fetch it. Primos carries
     * only the version, in every heartbeat; the data stays with the application.
     *
     * @return the term and version to store with the data, or empty when this node is not leading.
     * Leadership can be lost at any instant, so a present result is not a promise to still lead.
     */
    Optional<PublishedVersion> publishChange();

    /**
     * While this node leads, when the latest heartbeat a quorum of voters has answered was sent, on
     * {@link System#nanoTime()}'s base; empty otherwise. No successor is elected before {@code electionTimeoutMin}
     * after it, on the voters' clocks, so a lease ending sooner, by a margin for clock drift, cannot outlive this
     * leadership. This node stands down when that timeout runs out.
     */
    OptionalLong leadershipConfirmedNanos();

    /**
     * Hands leadership to the follower this node most recently heard from, and stays in the
     * cluster as a follower: a planned switchover, where {@link #stop()} would leave.
     *
     * <p>Best-effort, like the handover on {@link #stop()}. This node keeps leading until its
     * successor campaigns, so a transfer that does not happen changes nothing. The outcome is the
     * {@link PrimosListener#onRoleChanged} that follows, which the caller waits for with its own
     * deadline.
     *
     * @return whether the successor was told to campaign; false when this node is not leading,
     * not running, or has no follower it heard from within an election timeout
     * @throws IllegalStateException if called on the node thread, which only a listener executor
     * that runs callbacks on the caller's thread can do
     */
    boolean transferLeadership();

    /**
     * {@link #transferLeadership()} to a chosen follower.
     *
     * @return false also when {@code targetId} is this node, not a configured peer, a witness, a
     * peer that withdrew from elections, or one the probes have declared down
     */
    boolean transferLeadership(int targetId);

    /**
     * Whether {@link #transferLeadership(int)} would tell {@code targetId} to campaign now, asked
     * without telling it: for a caller that must prepare a transfer, such as handing work over,
     * and wants to know first that it is not doing so for nothing.
     *
     * <p>A withdrawal is learned from the target's heartbeat replies, so one made within the last
     * heartbeat interval may not show yet, and the answer can change before the transfer itself.
     *
     * @return false when this node is not leading or not running, or when {@code targetId} is this
     * node, not a configured peer, a witness, a peer that withdrew from elections, or one the probes
     * have declared down
     * @throws IllegalStateException if called on the node thread, as {@link #transferLeadership()}
     */
    boolean canTransferLeadershipTo(int targetId);

    /**
     * Takes this node out of elections, or puts it back: a node that is not electable keeps voting
     * but never campaigns, for maintenance or while the application is not fit to lead. A leader withdrawing
     * hands leadership over, as {@link #transferLeadership()} does, and keeps leading until a
     * successor takes it, so the cluster is never left without a leader by this call alone.
     *
     * <p>Kept across {@link #stop()} and {@link #start()}; a new node stands, as every node does by
     * default. A cluster whose every node withdraws has no leader.
     */
    void setElectable(boolean electable);

    /**
     * Whether this node stands for election; always false for a witness.
     */
    boolean isElectable();

    /**
     * Registers a listener. Allowed after {@link #start()}, in which case it is immediately
     * delivered a synthetic event describing the current state, so a late listener cannot miss the
     * transition it was registered for.
     */
    void addListener(PrimosListener listener);


    /**
     * Whether this node has been started and not yet stopped.
     *
     * <p>Distinguishes <em>not started yet</em> from every other state, which nothing else here
     * does: a node that has never joined reports {@link Role#FOLLOWER} exactly like a healthy one
     * that has. That matters wherever the start is deferred: a framework integration that hands
     * the application a built node and lets it choose when to join has no other way to tell a
     * deliberate wait from an application that forgot, and the second is silent.
     *
     * <p>Not a guard for anything. It is false both before {@link #start()} and after
     * {@link #stop()}, and says nothing about leadership: use {@link #roleAndTerm()} for that.
     */
    boolean isRunning();

    /**
     * The configuration this node was built with.
     */
    ClusterConfig config();
}
