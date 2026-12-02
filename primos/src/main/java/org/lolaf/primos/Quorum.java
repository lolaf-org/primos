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

import lombok.AccessLevel;
import lombok.Getter;
import lombok.Value;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * The arithmetic of a cluster's voter set, and the warnings that arithmetic deserves.
 *
 * <p>Quorum is always a majority of the <em>configured</em> voters, never of the reachable ones. A
 * cluster of five with two down still needs three votes; anything else is a split brain waiting to
 * be discovered.
 *
 * <p>Every node logs {@link #summary()} at startup, because it is the first thing anyone will want
 * when asking why a cluster did not fail over, and logging it beats reconstructing the voter set
 * from config files. It also logs any {@link #warnings()}: a configuration can be strictly worse
 * than an available alternative without being wrong, and primos says so rather than refusing to
 * start: refusing would break a legitimate transient, such as keeping a witness while scaling a
 * pair up to three nodes.
 *
 * <p>Two shapes are worth knowing before they are met in production. <strong>Two nodes with no
 * witness tolerates zero failures</strong>: it looks redundant and is not. And <strong>one node is
 * permanently the leader</strong>: quorum is one, so it elects itself and nothing can ever depose
 * it. Both are allowed, and both are warned about.
 */
@Value
public class Quorum {

    /**
     * Above this many voters, primos says so.
     *
     * <p>Raft clusters do not get more available by getting bigger: every added voter is another
     * thing that can fail, quorum grows with it, and elections take longer to conclude. Three and
     * five are the usual answers, seven is already unusual. primos also probes every peer from
     * every peer, so reachability traffic grows with the square of the cluster.
     *
     * <p>It is a warning rather than a refusal, like every other quorum-shape judgement here: a
     * large cluster is suboptimal, not incorrect.
     */
    public static final int MAX_RECOMMENDED_VOTERS = 7;

    String applicationName;
    int applicationNodes;
    boolean witness;
    int voters;
    int required;
    int faultTolerance;
    /**
     * Read through {@link #isKnown()}, which reads better than the generated accessor would.
     */
    @Getter(AccessLevel.NONE)
    boolean known;

    private Quorum(String applicationName) {
        this.applicationName = Objects.requireNonNull(applicationName, "applicationName");
        this.applicationNodes = 0;
        this.witness = true;
        this.voters = 0;
        this.required = Integer.MAX_VALUE;
        this.faultTolerance = 0;
        this.known = false;
    }

    private Quorum(String applicationName, int applicationNodes, boolean witness) {
        this.applicationName = Objects.requireNonNull(applicationName, "applicationName");
        this.known = true;
        if (applicationNodes < 1) {
            throw new IllegalArgumentException("a cluster has at least one application node, but was " + applicationNodes);
        }
        this.applicationNodes = applicationNodes;
        this.witness = witness;
        this.voters = applicationNodes + (witness ? 1 : 0);
        this.required = voters / 2 + 1;
        this.faultTolerance = voters - required;
    }

    /**
     * The arithmetic implied by a configuration.
     */
    public static Quorum of(ClusterConfig config) {
        Objects.requireNonNull(config, "config");
        if (config.isLearnedMembership()) {
            return unknown(config.applicationName());
        }
        return new Quorum(config.applicationName(), config.applicationNodeCount(),
                config.hasWitness());
    }

    /**
     * The arithmetic of a voter set nobody told us about: no quorum, ever reached.
     *
     * <p>The standalone witness server does not know how many nodes the clusters it serves have,
     * and deliberately does not need to: it never campaigns and never leads, so it never counts
     * votes; it only answers them. Rather than invent a plausible-looking number, this refuses.
     * If some future path did ask this witness whether it held a majority, "no" is the only answer
     * that cannot manufacture a leader.
     */
    public static Quorum unknown(String applicationName) {
        return new Quorum(applicationName);
    }

    private static String count(int count, String noun) {
        return count + " " + noun + (count == 1 ? "" : "s");
    }

    /**
     * Whether a given number of votes is a majority of the configured voters. Always false when
     * the voter set is not known; see {@link #unknown}.
     */
    public boolean isReached(int votes) {
        return known && votes >= required;
    }

    /**
     * Whether the voter set is configured, and so whether any of these numbers mean anything.
     */
    public boolean isKnown() {
        return known;
    }

    /**
     * The line every node logs at startup.
     */
    public String summary() {
        if (!known) {
            return "cluster '" + applicationName + "': served by a witness whose voter set is"
                    + " learned from traffic rather than configured";
        }
        return "cluster '" + applicationName + "': " + voters
                + (voters == 1 ? " voter (" : " voters (")
                + composition() + "), quorum " + required + ", tolerates " + count(faultTolerance, "failure");
    }

    /**
     * Configurations that are strictly worse than an available alternative, each naming the
     * alternative and its numbers. Empty when there is nothing useful to say.
     */
    public List<String> warnings() {
        List<String> warnings = new ArrayList<>(2);
        if (!known) {
            // Nothing can be said about a shape nobody described. The cluster's own nodes log
            // their quorum summary, which is where the operator sees it.
            return warnings;
        }

        if (voters > MAX_RECOMMENDED_VOTERS) {
            warnings.add("cluster '" + applicationName + "': " + voters + " voters is larger than"
                    + " Raft clusters benefit from. More voters means more things that can fail and"
                    + " a larger quorum, not better availability, and probe traffic grows with the"
                    + " square of the cluster size. Three or five is the usual answer.");
        }

        if (!witness && applicationNodes == 1) {
            // Deliberately allowed, and deliberately warned about. The behaviour is fine; what is
            // not fine is that an empty peer list looks exactly like this, and a cluster whose
            // nodes each failed to read their peers is a set of permanent leaders that all believe
            // they are healthy.
            warnings.add("cluster '" + applicationName + "': one node and no witness, so this node"
                    + " is the only voter. It elects itself about one election timeout after"
                    + " starting and leads for as long as it runs, and nothing can depose it:"
                    + " there is no majority to lose contact with.\nThat is a legitimate single"
                    + " instance deployment, and it is also what a mistyped or unread peer list"
                    + " looks like, in which case every node of the intended cluster is doing this"
                    + " at once and each of them is the leader.\nCheck that peers were meant to be"
                    + " omitted.");
        } else if (witness && applicationNodes % 2 == 1) {
            int withoutWitness = applicationNodes / 2 + 1;
            warnings.add("cluster '" + applicationName + "': the witness makes this cluster less available."
                    + " With it: " + voters + " voters (" + composition() + "), quorum " + required
                    + ", tolerating " + count(faultTolerance, "failure") + ". Without it: "
                    + count(applicationNodes, "node") + ", quorum " + withoutWitness
                    + ", tolerating the same " + count(faultTolerance, "failure") + ". A partition"
                    + " that leaves " + count(withoutWitness, "node") + " on one side keeps a leader"
                    + " without the witness and loses it with the witness. A witness only helps an"
                    + " even number of nodes: remove it.");
        } else if (!witness && applicationNodes == 2) {
            warnings.add("cluster '" + applicationName + "': 2 nodes with no witness tolerates"
                    + " zero failures. Any single failure or partition leaves this cluster with no"
                    + " leader at all, which is worse than running one node. Add a witness in a"
                    + " third failure domain to make it 3 voters with quorum 2.");
        } else if (!witness && applicationNodes % 2 == 0) {
            int withWitness = (applicationNodes + 1) / 2 + 1;
            warnings.add("cluster '" + applicationName + "': " + voters + " voters tolerate "
                    + count(faultTolerance, "failure") + ". Adding a witness would make " + (voters + 1)
                    + " voters needing " + withWitness + ", tolerating "
                    + count(voters + 1 - withWitness, "failure") + ".");
        }
        return Collections.unmodifiableList(warnings);
    }

    private String composition() {
        String nodes = count(applicationNodes, "node");
        return witness ? nodes + " + witness" : nodes;
    }
}
