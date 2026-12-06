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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lolaf.primos.store.FileStateStore;
import org.lolaf.primos.store.MemoryStateStore;
import org.lolaf.primos.store.StateStore;
import org.lolaf.primos.store.StateStoreException;
import org.lolaf.primos.transport.DatagramHandler;
import org.lolaf.primos.transport.LoopbackNetwork;
import org.lolaf.primos.transport.Transport;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/**
 * The public API, running for real: its own thread, its own socket, its own clock.
 */
class PrimosNodeTest {

    private static final Timings FAST = Timings.builder()
            .heartbeatInterval(Duration.ofMillis(20))
            .electionTimeoutMin(Duration.ofMillis(100))
            .electionTimeoutMax(Duration.ofMillis(200))
            .probeInterval(Duration.ofMillis(100))
            .build();

    private final LoopbackNetwork network = new LoopbackNetwork();
    private final List<PrimosNode> started = new ArrayList<>();
    private ExecutorService executor;

    @TempDir
    Path stateDirectory;

    private static ClusterConfig cluster(int id, int... peerIds) {
        List<Peer> peers = new ArrayList<>();
        for (int peerId : peerIds) {
            peers.add(Peer.application(peerId, "loopback", 7000 + peerId));
        }
        return ClusterConfig.builder()
                .applicationName("orders")
                .nodeId(id)
                .peers(peers)
                .timings(FAST)
                .build();
    }

    // ------------------------------------------------------------- lifecycle

    private static int leaderCount(PrimosNode... nodes) {
        int leaders = 0;
        for (PrimosNode node : nodes) {
            if (node.role().isLeader()) {
                leaders++;
            }
        }
        return leaders;
    }

    @AfterEach
    void stopEverything() {
        started.forEach(PrimosNode::stop);
        if (executor != null) {
            executor.shutdownNow();
        }
    }

    @Test
    void a_single_node_leads_itself() {
        PrimosNode node = start(builder(1));

        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());
        assertThat(node.roleAndTerm().isLeader()).isTrue();

        Leader leader = node.leader().orElseThrow(AssertionError::new);
        assertThat(leader.id()).isEqualTo(1);
        assertThat(leader.isSelf())
                .as("leading itself is present and says so; empty would mean nobody leads")
                .isTrue();
        assertThat(leader.peer()).isEmpty();
    }

    @Test
    void start_returns_before_a_leader_exists_rather_than_pretending_otherwise() {
        PrimosNode node = start(builder(1, 2, 3));

        assertThat(node.role())
                .as("an election takes at least one election timeout; start() must not block for it")
                .isEqualTo(Role.FOLLOWER);
    }

    /**
     * Idempotent, like {@code stop()}. Both are reached from lifecycle callbacks and shutdown
     * hooks, where throwing would turn an ordering the caller cannot see into a failure.
     */
    @Test
    void starting_twice_is_a_no_op() {
        RecordingStats recorded = new RecordingStats();
        PrimosNode node = start(builder(1).statsListener(recorded));
        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());
        long wonBefore = recorded.electionsWon.get();

        node.start();

        assertThat(node.isRunning()).isTrue();
        assertThat(recorded.electionsWon.get())
                .as("the running node was left alone, not torn down and rebuilt: a replacement"
                        + " would have had to win an election of its own")
                .isEqualTo(wonBefore);
    }

    @Test
    void stopping_twice_is_harmless_because_it_ends_up_in_shutdown_hooks() {
        PrimosNode node = start(builder(1));

        assertThatCode(() -> {
            node.stop();
            node.stop();
        }).doesNotThrowAnyException();
    }

    @Test
    void a_stopped_node_stops_claiming_leadership() {
        PrimosNode node = start(builder(1));
        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());

        node.stop();

        assertThat(node.role())
                .as("an application that checks after shutdown must not be told it is in charge")
                .isNotEqualTo(Role.LEADER);
        assertThat(node.roleAndTerm().isLeader()).isFalse();
        assertThat(node.leader()).isEmpty();
    }

    @Test
    void stopping_tells_the_listeners_that_leadership_is_over() {
        Recording events = new Recording();
        PrimosNode node = start(builder(1).listener(events));
        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());

        node.stop();

        assertThat(events.roles).endsWith("LEADER->FOLLOWER");
        assertThat(events.leaders).endsWith("none");
    }

    // ------------------------------------------------------------- a cluster

    @Test
    void it_can_be_closed_in_try_with_resources() {
        PrimosNode node = builder(1).build();
        node.start();

        assertThatCode(node::close).doesNotThrowAnyException();
    }

    @Test
    void the_node_s_threads_are_daemons_named_after_the_cluster() {
        Recording events = new Recording();
        start(builder(1).listener(events));
        await().atMost(5, TimeUnit.SECONDS).until(() -> !events.threads.isEmpty());

        List<Thread> ours = Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().startsWith("primos-orders-1"))
                .collect(java.util.stream.Collectors.toList());

        assertThat(ours).extracting(Thread::getName)
                .contains("primos-orders-1", "primos-orders-1-events");
        assertThat(ours).as("a forgotten node must never hold a JVM open").allMatch(Thread::isDaemon);
    }

    @Test
    void three_real_nodes_on_three_real_threads_elect_one_leader() {
        PrimosNode one = start(builder(1, 2, 3));
        PrimosNode two = start(builder(2, 1, 3));
        PrimosNode three = start(builder(3, 1, 2));

        await().atMost(10, TimeUnit.SECONDS)
                .until(() -> leaderCount(one, two, three) == 1);

        assertThat(leaderCount(one, two, three)).isEqualTo(1);
    }

    // ------------------------------------------------------------- listeners

    @Test
    void the_followers_learn_who_leads() {
        PrimosNode one = start(builder(1, 2, 3));
        PrimosNode two = start(builder(2, 1, 3));
        PrimosNode three = start(builder(3, 1, 2));

        await().atMost(10, TimeUnit.SECONDS).until(() ->
                one.leader().isPresent() && two.leader().isPresent()
                        && three.leader().isPresent());

        int leaderId = one.leader().orElseThrow(AssertionError::new).id();
        assertThat(two.leader()).map(Leader::id).hasValue(leaderId);
        assertThat(three.leader()).map(Leader::id).hasValue(leaderId);

        // The nodes agree on who leads, not on the object describing it: whichever node holds it
        // reports itself, and the other two report a peer they can forward work to.
        int selves = 0;
        for (PrimosNode node : new PrimosNode[]{one, two, three}) {
            Leader leader = node.leader().orElseThrow(AssertionError::new);
            if (leader.isSelf()) {
                selves++;
            } else {
                assertThat(leader.peer()).map(Peer::id).hasValue(leaderId);
            }
        }
        assertThat(selves).isEqualTo(1);
    }

    /**
     * A node joining a cluster that already has a leader stays a follower while its term moves up to the leader's,
     * so no role change carries the new term. It used to keep reporting term 0 beside a known leader.
     */
    @Test
    void a_follower_learning_a_leader_reports_the_leaders_term() {
        PrimosNode one = start(builder(1, 2, 3));
        PrimosNode two = start(builder(2, 1, 3));
        await().atMost(10, TimeUnit.SECONDS).until(() -> leaderCount(one, two) == 1);
        List<String> reported = new CopyOnWriteArrayList<>();
        AtomicReference<PrimosNode> three = new AtomicReference<>();
        three.set(builder(3, 1, 2).listener(new PrimosListener() {
            @Override
            public void onLeaderChanged(Optional<Leader> leader, long term) {
                if (leader.isPresent()) {
                    reported.add("leader's term " + term + ", roleAndTerm " + three.get().roleAndTerm().term());
                }
            }
        }).build());
        three.get().start();
        started.add(three.get());

        await().atMost(10, TimeUnit.SECONDS).until(() -> !reported.isEmpty());

        long term = three.get().roleAndTerm().term();
        assertThat(term).isPositive();
        assertThat(reported.get(0)).isEqualTo("leader's term " + term + ", roleAndTerm " + term);
    }

    @Test
    void role_is_answerable_from_any_thread() throws Exception {
        PrimosNode node = start(builder(1));
        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());

        executor = Executors.newSingleThreadExecutor();
        Role fromElsewhere = executor.submit(node::role).get(5, TimeUnit.SECONDS);

        assertThat(fromElsewhere).isEqualTo(Role.LEADER);
    }

    @Test
    void a_listener_registered_before_start_sees_the_first_transition() {
        Recording events = new Recording();
        PrimosNode node = start(builder(1).listener(events));

        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());
        await().atMost(5, TimeUnit.SECONDS).until(() -> events.roles.size() >= 2);

        assertThat(events.roles)
                .as("every transition is reported, not just the final state")
                .containsExactly("FOLLOWER->CANDIDATE", "CANDIDATE->LEADER");
        assertThat(events.leaders).contains("1");
    }

    @Test
    void a_listener_added_after_start_is_told_the_state_it_missed() {
        PrimosNode node = start(builder(1));
        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());

        Recording late = new Recording();
        node.addListener(late);

        await().atMost(5, TimeUnit.SECONDS).until(() -> !late.leaders.isEmpty());
        assertThat(late.roles)
                .as("it registered too late for the transition, so it is told where things stand")
                .containsExactly("LEADER->LEADER");
        assertThat(late.leaders).containsExactly("1");
    }

    @Test
    void a_listener_that_throws_neither_kills_the_node_nor_silences_the_others() {
        Recording good = new Recording();
        PrimosNode node = start(builder(1)
                .listener(new PrimosListener() {
                    @Override
                    public void onRoleChanged(Role previous, Role current, long term) {
                        throw new IllegalStateException("this listener is broken");
                    }
                })
                .listener(good));

        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());
        await().atMost(5, TimeUnit.SECONDS).until(() -> good.roles.size() >= 2);

        assertThat(good.roles).containsExactly("FOLLOWER->CANDIDATE", "CANDIDATE->LEADER");
        assertThat(node.role()).isEqualTo(Role.LEADER);
    }

    @Test
    void callbacks_run_on_the_node_s_events_thread_by_default() {
        Recording events = new Recording();
        start(builder(1).listener(events));

        await().atMost(5, TimeUnit.SECONDS).until(() -> !events.threads.isEmpty());

        assertThat(events.threads).allSatisfy(name ->
                assertThat(name).isEqualTo("primos-orders-1-events"));
    }

    @Test
    void a_blocked_listener_does_not_stall_the_node_by_default() {
        CountDownLatch release = new CountDownLatch(1);
        PrimosNode node = start(builder(1).listener(new PrimosListener() {
            @Override
            public void onRoleChanged(Role previous, Role current, long term) {
                awaitQuietly(release);
            }
        }));
        try {
            await().atMost(5, TimeUnit.SECONDS).until(() -> node.leadershipConfirmedNanos().isPresent());
            long first = node.leadershipConfirmedNanos().getAsLong();

            await().atMost(5, TimeUnit.SECONDS)
                    .alias("the loop keeps turning while the only listener is stuck")
                    .until(() -> node.leadershipConfirmedNanos().getAsLong() > first);
        } finally {
            release.countDown();
        }
    }

    @Test
    void a_listener_can_transfer_leadership_and_gets_a_real_answer() {
        List<PrimosNode> nodes = new ArrayList<>();
        nodes.add(start(builder(1, 2, 3)));
        nodes.add(start(builder(2, 1, 3)));
        nodes.add(start(builder(3, 1, 2)));
        await().atMost(5, TimeUnit.SECONDS).until(() -> leaderCount(nodes.toArray(new PrimosNode[0])) == 1);
        PrimosNode leader = nodes.stream().filter(n -> n.role().isLeader()).findFirst().get();
        await().atMost(5, TimeUnit.SECONDS).until(() -> leader.leadershipConfirmedNanos().isPresent());
        AtomicReference<Boolean> answer = new AtomicReference<>();
        leader.addListener(new PrimosListener() {
            @Override
            public void onLeaderVersion(Leader who, long term, long version) {
                answer.compareAndSet(null, leader.transferLeadership());
            }
        });

        long startedAt = System.nanoTime();
        leader.publishChange();

        await().atMost(4, TimeUnit.SECONDS).until(() -> answer.get() != null);
        assertThat(answer.get()).isTrue();
        assertThat(Duration.ofNanos(System.nanoTime() - startedAt))
                .as("far short of the stop timeout a self-wait would burn")
                .isLessThan(Duration.ofSeconds(3));
        await().atMost(5, TimeUnit.SECONDS).until(() -> !leader.role().isLeader());
    }

    @Test
    void a_leader_answers_whether_it_can_transfer_without_transferring() {
        PrimosNode one = start(builder(1, 2, 3));
        PrimosNode two = start(builder(2, 1, 3));
        PrimosNode three = start(builder(3, 1, 2));
        await().atMost(5, TimeUnit.SECONDS).until(() -> leaderCount(one, two, three) == 1);
        PrimosNode leader = Stream.of(one, two, three).filter(n -> n.role().isLeader()).findFirst().get();
        PrimosNode follower = Stream.of(one, two, three).filter(n -> !n.role().isLeader()).findFirst().get();
        int followerId = follower.config().nodeId();
        await().atMost(5, TimeUnit.SECONDS).until(() -> leader.canTransferLeadershipTo(followerId));

        follower.setElectable(false);

        await().atMost(5, TimeUnit.SECONDS).until(() -> !leader.canTransferLeadershipTo(followerId));
        assertThat(leader.role().isLeader()).as("asking hands nothing over").isTrue();
        assertThat(follower.canTransferLeadershipTo(leader.config().nodeId())).as("asked of a follower").isFalse();
    }

    @Test
    void transferring_from_the_node_thread_is_refused_at_once() {
        AtomicReference<Throwable> anyFollower = new AtomicReference<>();
        AtomicReference<Throwable> chosen = new AtomicReference<>();
        AtomicReference<Throwable> asked = new AtomicReference<>();
        AtomicReference<Long> tookNanos = new AtomicReference<>();
        AtomicReference<PrimosNode> self = new AtomicReference<>();
        PrimosNode node = builder(1).listenerExecutor(Runnable::run).listener(new PrimosListener() {
            @Override
            public void onLeaderVersion(Leader who, long term, long version) {
                long startedAt = System.nanoTime();
                anyFollower.compareAndSet(null, thrownBy(() -> self.get().transferLeadership()));
                chosen.compareAndSet(null, thrownBy(() -> self.get().transferLeadership(2)));
                asked.compareAndSet(null, thrownBy(() -> self.get().canTransferLeadershipTo(2)));
                tookNanos.compareAndSet(null, System.nanoTime() - startedAt);
            }
        }).build();
        self.set(node);
        node.start();
        started.add(node);
        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());

        node.publishChange();

        await().atMost(4, TimeUnit.SECONDS).until(() -> tookNanos.get() != null);
        assertThat(anyFollower.get()).isInstanceOf(IllegalStateException.class).hasMessageContaining("node thread");
        assertThat(chosen.get()).isInstanceOf(IllegalStateException.class);
        assertThat(asked.get()).isInstanceOf(IllegalStateException.class).hasMessageContaining("canTransferLeadershipTo");
        assertThat(Duration.ofNanos(tookNanos.get())).isLessThan(Duration.ofSeconds(1));
        assertThat(node.role().isLeader()).isTrue();
    }

    @Test
    void stop_returns_after_the_callbacks_already_queued() {
        List<String> delivered = new CopyOnWriteArrayList<>();
        PrimosNode node = start(builder(1).listener(new PrimosListener() {
            @Override
            public void onRoleChanged(Role previous, Role current, long term) {
                sleepQuietly(100);
                delivered.add(previous + "->" + current);
            }
        }));
        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());

        node.stop();

        assertThat(delivered).last().isEqualTo("LEADER->FOLLOWER");
    }

    @Test
    void a_stuck_listener_cannot_hold_stop_past_its_timeout() {
        CountDownLatch release = new CountDownLatch(1);
        PrimosNode node = start(builder(1).stopTimeout(Duration.ofMillis(300)).listener(new PrimosListener() {
            @Override
            public void onRoleChanged(Role previous, Role current, long term) {
                awaitQuietly(release);
            }
        }));
        try {
            await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());
            long startedAt = System.nanoTime();

            node.stop();

            assertThat(Duration.ofNanos(System.nanoTime() - startedAt)).isLessThan(Duration.ofSeconds(3));
            assertThat(node.isRunning()).isFalse();
        } finally {
            release.countDown();
        }
    }

    @Test
    void stop_from_a_listener_does_not_wait_on_itself() {
        AtomicReference<PrimosNode> self = new AtomicReference<>();
        AtomicReference<Long> tookNanos = new AtomicReference<>();
        PrimosNode node = builder(1).listener(new PrimosListener() {
            @Override
            public void onRoleChanged(Role previous, Role current, long term) {
                if (current == Role.LEADER) {
                    long startedAt = System.nanoTime();
                    self.get().stop();
                    tookNanos.set(System.nanoTime() - startedAt);
                }
            }
        }).build();
        self.set(node);
        node.start();
        started.add(node);

        await().atMost(10, TimeUnit.SECONDS).until(() -> tookNanos.get() != null);

        assertThat(Duration.ofNanos(tookNanos.get())).isLessThan(Duration.ofSeconds(3));
        assertThat(node.isRunning()).isFalse();
    }

    private static Throwable thrownBy(Runnable action) {
        try {
            action.run();
            return null;
        } catch (Throwable thrown) {
            return thrown;
        }
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void reject(Runnable task) {
        throw new RejectedExecutionException("this executor has been shut down");
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ---------------------------------------------------------------- stats

    @Test
    void an_executor_moves_dispatch_off_the_node_thread() {
        executor = Executors.newSingleThreadExecutor(
                runnable -> new Thread(runnable, "my-listener-thread"));
        Recording events = new Recording();
        start(builder(1).listener(events).listenerExecutor(executor));

        await().atMost(5, TimeUnit.SECONDS).until(() -> !events.threads.isEmpty());

        assertThat(events.threads).allSatisfy(name ->
                assertThat(name).isEqualTo("my-listener-thread"));
    }

    @Test
    void an_executor_that_rejects_events_costs_the_node_nothing() {
        PrimosNode node = start(builder(1).listener(new PrimosListener() {
        }).listenerExecutor(PrimosNodeTest::reject));

        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());
        node.publishChange();
        sleepQuietly(100);

        assertThat(node.role()).isEqualTo(Role.LEADER);
        assertThat(node.isRunning()).isTrue();
    }

    @Test
    void stop_releases_the_transport_even_when_the_executor_rejects_the_last_events() {
        TrackingTransport transport = new TrackingTransport(network.transportFor(1));
        PrimosNode node = PrimosNode.builder()
                .clusterConfig(cluster(1))
                .store(MemoryStateStore::new)
                .transport(() -> transport)
                .listener(new PrimosListener() {
                })
                .listenerExecutor(PrimosNodeTest::reject)
                .build();
        node.start();
        started.add(node);
        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());

        node.stop();

        assertThat(transport.closed).isTrue();
    }

    @Test
    void a_slow_listener_does_not_break_the_node() {
        PrimosNode node = start(builder(1).listener(new PrimosListener() {
            @Override
            public void onRoleChanged(Role previous, Role current, long term) {
                try {
                    Thread.sleep(150);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }));

        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());
        assertThat(node.role()).isEqualTo(Role.LEADER);
    }

    @Test
    void the_listener_reports_what_the_node_has_been_doing() {
        RecordingStats recorded = new RecordingStats();
        PrimosNode node = start(builder(1).statsListener(recorded));

        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());
        await().atMost(5, TimeUnit.SECONDS).until(() -> recorded.electionsWon.get() > 0);

        assertThat(node.roleAndTerm().role()).isEqualTo(Role.LEADER);
        assertThat(node.roleAndTerm().term()).isPositive();
        assertThat(recorded.campaignsWon)
                .as("how long the campaign took, which no snapshot could have carried: it begins"
                        + " and ends between any two samples")
                .isNotEmpty();
        assertThat(recorded.totalDrops()).isZero();
    }

    // -------------------------------------------------------------- builder

    @Test
    void stats_can_be_read_from_inside_a_callback() {
        AtomicReference<Role> seen = new AtomicReference<>();
        PrimosNode[] node = new PrimosNode[1];
        node[0] = start(builder(1).listener(new PrimosListener() {
            @Override
            public void onRoleChanged(Role previous, Role current, long term) {
                if (current == Role.LEADER) {
                    // A callback runs on the node thread, mid-turn, and reads the node's own
                    // published role, which is what it is doing now, not last turn.
                    seen.set(node[0].role());
                }
            }
        }));

        await().atMost(5, TimeUnit.SECONDS).until(() -> seen.get() != null);
        assertThat(seen.get()).isEqualTo(Role.LEADER);
    }

    @Test
    void every_peer_is_probed_once_a_cluster_is_running() {
        RecordingStats recorded = new RecordingStats();
        start(builder(1, 2, 3).statsListener(recorded));
        start(builder(2, 1, 3));
        start(builder(3, 1, 2));

        await().atMost(10, TimeUnit.SECONDS).until(() -> recorded.probeRoundTrips.size() >= 2);

        assertThat(recorded.probeRoundTrips)
                .as("a round trip per probe, every one of them, rather than the last per peer")
                .isNotEmpty();
    }

    @Test
    void a_node_without_a_store_is_refused_with_the_reason() {
        assertThatThrownBy(() -> PrimosNode.builder()
                .clusterConfig(cluster(1))
                .transport(() -> network.transportFor(1))
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("state store is required")
                .hasMessageContaining("elect two leaders");
    }

    @Test
    void a_null_stats_listener_is_refused_at_build_time() {
        assertThatThrownBy(() -> builder(1).statsListener(null).build())
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("statsListener");
    }

    @Test
    void an_unknown_mac_algorithm_is_refused_at_build_time() {
        // Better here than as a cluster that comes up, talks to nobody, and counts BAD_TAG.
        assertThatThrownBy(() -> PrimosNode.builder()
                .clusterConfig(cluster(1))
                .transport(() -> network.transportFor(1))
                .store(MemoryStateStore::new)
                .clusterSecret("a-secret".getBytes())
                .macAlgorithm("HmacNoSuchThing")
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("HmacNoSuchThing");
    }

    @Test
    void a_cluster_can_authenticate_with_another_algorithm() {
        byte[] secret = "a-shared-cluster-secret".getBytes();
        RecordingStats recorded = new RecordingStats();
        PrimosNode one = start(builder(1, 2)
                .statsListener(recorded).clusterSecret(secret).macAlgorithm("HmacSHA512"));
        start(builder(2, 1).clusterSecret(secret).macAlgorithm("HmacSHA512"));

        await().atMost(10, TimeUnit.SECONDS).until(() -> one.roleAndTerm().term() > 0);

        assertThat(recorded.totalDrops())
                .as("a 64-byte tag is longer, and otherwise no different")
                .isZero();
    }

    @Test
    void a_node_without_a_transport_is_refused() {
        assertThatThrownBy(() -> PrimosNode.builder()
                .clusterConfig(cluster(1))
                .store(MemoryStateStore::new)
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("transport is required");
    }

    @Test
    void a_node_without_a_cluster_configuration_is_refused() {
        assertThatThrownBy(() -> PrimosNode.builder()
                .store(MemoryStateStore::new)
                .transport(() -> network.transportFor(1))
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("cluster configuration is required");
    }

    // -------------------------------------------------------------- helpers

    @Test
    void the_configuration_rules_are_applied_where_the_configuration_is_built() {
        // No longer this builder's job, and worth a test saying so: the cluster's shape is
        // validated once, by ClusterConfig, rather than at whichever of two entry points was used.
        assertThatThrownBy(() -> ClusterConfig.builder()
                .applicationName("a name with spaces").nodeId(1).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("printable ASCII");
    }

    @Test
    void a_secret_is_copied_so_the_caller_can_wipe_theirs() {
        byte[] secret = "a-shared-cluster-secret".getBytes();
        PrimosNode node = builder(1).clusterSecret(secret).build();
        java.util.Arrays.fill(secret, (byte) 0);

        assertThatCode(node::start).doesNotThrowAnyException();
        started.add(node);
    }

    // ---------------------------------------------------------- restartability

    /**
     * A restart must not be a way to bring a broken node back into a vote. FAILED means something
     * this node depends on is broken; rejoining would not fix it and would put a node with, say, an
     * unwritable store back where its answers count.
     */
    @Test
    void a_failed_node_is_not_restartable() {
        PrimosNode node = PrimosNode.builder()
                .clusterConfig(cluster(1))
                .store(FailingStore::new)
                .transport(() -> network.transportFor(1))
                .build();
        started.add(node);

        node.start();
        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role() == Role.FAILED);
        node.stop();

        assertThatThrownBy(node::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("has failed and cannot be restarted");
    }

    // -------------------------------------------------------- failing to start

    @Test
    void a_corrupt_state_file_fails_start_and_the_node_says_it_is_not_running() throws IOException {
        Files.write(stateDirectory.resolve("state"), new byte[] {1, 2, 3});
        TrackingTransport transport = new TrackingTransport(network.transportFor(1));
        PrimosNode node = fileBackedNode(transport);

        assertThatThrownBy(node::start).isInstanceOf(StateStoreException.class);

        assertThat(node.isRunning()).as("nothing is voting, so nothing may claim to be").isFalse();
        assertThat(node.role().isLeader()).isFalse();
        assertThat(transport.closed).as("a socket left bound blocks the retry").isTrue();
    }

    @Test
    void a_repaired_state_file_lets_the_same_node_start_with_its_term() throws IOException {
        Files.write(stateDirectory.resolve("state"), new byte[] {1, 2, 3});
        PrimosNode node = fileBackedNode(network.transportFor(1));
        assertThatThrownBy(node::start).isInstanceOf(StateStoreException.class);

        try (FileStateStore repair = new FileStateStore(stateDirectory)) {
            repair.save(7, -1);
        }

        node.start();
        started.add(node);
        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role().isLeader());
        assertThat(node.roleAndTerm().term()).isGreaterThan(7);
    }

    @Test
    void a_valid_state_file_starts_normally() {
        try (FileStateStore seeded = new FileStateStore(stateDirectory)) {
            seeded.save(7, -1);
        }
        PrimosNode node = fileBackedNode(network.transportFor(1));

        node.start();
        started.add(node);

        assertThat(node.isRunning()).isTrue();
    }

    @Test
    void any_exception_from_loading_fails_start_too() {
        TrackingTransport transport = new TrackingTransport(network.transportFor(1));
        PrimosNode node = PrimosNode.builder()
                .clusterConfig(cluster(1))
                .store(() -> new FailingStore() {
                    @Override
                    public org.lolaf.primos.store.PersistentState load() {
                        throw new IllegalArgumentException("not a storage exception at all");
                    }
                })
                .transport(() -> transport)
                .build();

        assertThatThrownBy(node::start).isInstanceOf(IllegalArgumentException.class);
        assertThat(node.isRunning()).isFalse();
        assertThat(transport.closed).isTrue();
    }

    @Test
    void an_error_escaping_the_loop_leaves_the_node_not_running() {
        TrackingTransport transport = new TrackingTransport(network.transportFor(1));
        PrimosNode node = fileBackedNode(transport);
        node.start();
        started.add(node);

        transport.failNextPoll = new StackOverflowError("a deliberately fatal poll");

        await().atMost(5, TimeUnit.SECONDS).until(() -> node.role() == Role.FAILED);
        await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThat(node.isRunning()).isFalse());
    }

    /**
     * Restarting while a thread that outlived its stop() is alive would put two threads on one node.
     */
    @Test
    void a_node_whose_thread_outlived_its_stop_refuses_to_start_until_it_is_gone() throws InterruptedException {
        WedgedTransport wedged = new WedgedTransport();
        PrimosNode node = builder(1).transport(() -> wedged).stopTimeout(Duration.ofMillis(50)).build();
        node.start();
        started.add(node);
        assertThat(wedged.polling.await(5, TimeUnit.SECONDS))
                .as("the thread has to be inside poll, or stop() simply wins the race")
                .isTrue();

        node.stop();

        assertThatThrownBy(node::start).isInstanceOf(IllegalStateException.class);

        wedged.released.countDown();
        await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThatCode(node::start).doesNotThrowAnyException());
        assertThat(node.isRunning()).isTrue();
    }

    private PrimosNode fileBackedNode(Transport transport) {
        return PrimosNode.builder()
                .clusterConfig(cluster(1))
                .store(() -> new FileStateStore(stateDirectory))
                .transport(() -> transport)
                .build();
    }

    private PrimosNode start(org.lolaf.primos.PrimosNodeBuilder builder) {
        PrimosNode node = builder.build();
        node.start();
        started.add(node);
        return node;
    }

    private org.lolaf.primos.PrimosNodeBuilder builder(int id, int... peerIds) {
        return PrimosNode.builder()
                .clusterConfig(cluster(id, peerIds))
                .store(MemoryStateStore::new)
                .transport(() -> network.transportFor(id));
    }

    /**
     * Persists nothing and refuses, which drives the node into FAILED through its own loop.
     */
    private static class FailingStore implements StateStore {

        @Override
        public org.lolaf.primos.store.PersistentState load() {
            return new org.lolaf.primos.store.PersistentState(0, -1);
        }

        @Override
        public void save(long currentTerm, int votedFor) {
            throw new org.lolaf.primos.store.StateStoreException("this disk is broken");
        }

        @Override
        public boolean isDurable() {
            return true;
        }

        @Override
        public void close() {
            // nothing to do
        }
    }

    private static final class WedgedTransport implements Transport {

        private final CountDownLatch polling = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        @Override
        public SendDropReason send(int peerId, ByteBuffer datagram) {
            return null;
        }

        @Override
        public int poll(long timeoutNanos, DatagramHandler handler) {
            polling.countDown();
            try {
                released.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return 0;
        }

        @Override
        public void wakeup() {
            // Deliberately nothing: this is the thread stop() cannot get back.
        }

        @Override
        public void close() {
            // nothing to do
        }
    }

    private static final class TrackingTransport implements Transport {

        private final Transport delegate;
        private volatile boolean closed;
        private volatile Error failNextPoll;

        private TrackingTransport(Transport delegate) {
            this.delegate = delegate;
        }

        @Override
        public SendDropReason send(int peerId, ByteBuffer datagram) {
            return delegate.send(peerId, datagram);
        }

        @Override
        public int poll(long timeoutNanos, DatagramHandler handler) {
            Error failure = failNextPoll;
            if (failure != null) {
                throw failure;
            }
            return delegate.poll(Math.min(timeoutNanos, TimeUnit.MILLISECONDS.toNanos(5)), handler);
        }

        @Override
        public void wakeup() {
            delegate.wakeup();
        }

        @Override
        public void close() {
            closed = true;
            delegate.close();
        }
    }

    /**
     * Records what a listener was told, and on which thread.
     */
    private static final class Recording implements PrimosListener {

        private final List<String> roles = new CopyOnWriteArrayList<>();
        private final List<String> leaders = new CopyOnWriteArrayList<>();
        private final List<String> threads = new CopyOnWriteArrayList<>();
        private final AtomicInteger peerEvents = new AtomicInteger();

        @Override
        public void onRoleChanged(Role previous, Role current, long term) {
            roles.add(previous + "->" + current);
            threads.add(Thread.currentThread().getName());
        }

        @Override
        public void onLeaderChanged(Optional<Leader> leader, long term) {
            leaders.add(leader.map(l -> String.valueOf(l.id())).orElse("none"));
        }

        @Override
        public void onPeerUp(Peer peer) {
            peerEvents.incrementAndGet();
        }

        @Override
        public void onPeerDown(Peer peer, PeerDownReason reason) {
            peerEvents.incrementAndGet();
        }
    }
}
