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

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Every event, found by reflection: a wrapper that does not override one falls back to the interface's empty default,
 * and that event silently never reaches the sink.
 */
class StatsListenerWrappersTest {

    static Stream<Method> events() {
        return Arrays.stream(PrimosStatsListener.class.getMethods()).filter(method -> !Modifier.isStatic(method.getModifiers()));
    }

    @ParameterizedTest
    @MethodSource("events")
    void a_guarded_listener_passes_every_event_on_with_its_arguments(Method event) throws Exception {
        List<String> received = new ArrayList<>();
        Object[] arguments = argumentsFor(event);

        fire(event, PrimosStatsListener.guarded(recording("sink", received), "orders", 1), arguments);

        assertThat(received).containsExactly("sink " + event.getName() + Arrays.toString(arguments));
    }

    @ParameterizedTest
    @MethodSource("events")
    void a_guarded_listener_keeps_a_throwing_sink_from_the_node(Method event) {
        PrimosStatsListener guarded = PrimosStatsListener.guarded(throwing(), "orders", 1);

        assertThatCode(() -> fire(event, guarded, argumentsFor(event))).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @MethodSource("events")
    void a_composite_passes_every_event_to_each_sink_in_order(Method event) throws Exception {
        List<String> received = new ArrayList<>();
        Object[] arguments = argumentsFor(event);

        fire(event, PrimosStatsListener.of(recording("first", received), recording("second", received)), arguments);

        String call = event.getName() + Arrays.toString(arguments);
        assertThat(received).containsExactly("first " + call, "second " + call);
    }

    /**
     * Distinct values per position, so a wrapper passing arguments in the wrong order fails.
     */
    private static Object[] argumentsFor(Method event) {
        Class<?>[] types = event.getParameterTypes();
        Object[] arguments = new Object[types.length];
        for (int i = 0; i < types.length; i++) {
            if (types[i] == long.class) {
                arguments[i] = 100L + i;
            } else if (types[i] == int.class) {
                arguments[i] = 10 + i;
            } else if (types[i].isEnum()) {
                Object[] constants = types[i].getEnumConstants();
                arguments[i] = constants[constants.length - 1];
            } else {
                throw new IllegalArgumentException("No test value for " + types[i] + " of " + event);
            }
        }
        return arguments;
    }

    private static void fire(Method event, PrimosStatsListener listener, Object[] arguments) throws Exception {
        try {
            event.invoke(listener, arguments);
        } catch (InvocationTargetException e) {
            throw (Exception) e.getCause();
        }
    }

    private static PrimosStatsListener recording(String name, List<String> received) {
        return sink((event, arguments) -> received.add(name + " " + event.getName() + Arrays.toString(arguments)));
    }

    private static PrimosStatsListener throwing() {
        return sink((event, arguments) -> {
            throw new IllegalStateException("a broken counter");
        });
    }

    private static PrimosStatsListener sink(EventHandler handler) {
        return (PrimosStatsListener) Proxy.newProxyInstance(PrimosStatsListener.class.getClassLoader(),
                new Class<?>[]{PrimosStatsListener.class}, (proxy, method, arguments) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        throw new UnsupportedOperationException(method.getName());
                    }
                    handler.on(method, arguments);
                    return null;
                });
    }

    private interface EventHandler {
        void on(Method event, Object[] arguments);
    }
}
