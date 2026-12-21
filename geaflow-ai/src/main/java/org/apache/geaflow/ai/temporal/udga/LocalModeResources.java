/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.geaflow.ai.temporal.udga;

import com.baidu.brpc.server.CommunicationServer;
import io.netty.channel.Channel;
import io.netty.channel.EventLoopGroup;
import io.netty.util.concurrent.EventExecutor;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.geaflow.cluster.rpc.RpcEndpointRef;
import org.apache.geaflow.cluster.rpc.RpcEndpointRefFactory;
import org.apache.geaflow.cluster.rpc.RpcEndpointRefFactory.EndpointRefID;
import org.apache.hadoop.fs.FileSystem;

/** Releases resources added by one exclusive, finite TemporalLocalRunner job. */
final class LocalModeResources implements AutoCloseable {

    // shortcut: pinned Java 8/Hadoop/BRPC/Netty internals; replace when Local Mode exposes scoped close.
    private final Map<Object, FileSystem> files = uniqueFileSystems();
    private final Map<EndpointRefID, RpcEndpointRef> refs = rpcRefs();
    private final Set<Thread> hooks = shutdownHooks();

    LocalModeResources() throws Exception {
    }

    @Override
    public void close() throws Exception {
        List<AutoCloseable> cleanup = new ArrayList<>();
        for (Thread hook : shutdownHooks()) {
            if (hooks.contains(hook)) {
                continue;
            }
            Object target = field(hook, Thread.class, "target");
            String name = target == null ? "" : target.getClass().getName();
            if ("com.baidu.brpc.server.CommunicationServer$1".equals(name)) {
                CommunicationServer server = (CommunicationServer) field(target, target.getClass(), "this$0");
                cleanup.add(() -> closeChannels(server.getBossGroup(), server.getPort()));
                cleanup.add(() -> closeChannels(server.getWorkerGroup(), server.getPort()));
                cleanup.add(() -> {
                    try {
                        Set<Object> services = Collections.newSetFromMap(new IdentityHashMap<>());
                        services.addAll(server.getServiceList());
                        server.shutdown();
                        server.getServiceManager().getServiceMap().entrySet()
                            .removeIf(entry -> services.contains(entry.getValue().getTarget()));
                        server.getServiceList().clear();
                    } finally {
                        Runtime.getRuntime().removeShutdownHook(hook);
                    }
                });
            } else if (name.startsWith("org.apache.geaflow.cluster.common.AbstractComponent$$Lambda")) {
                cleanup.add(() -> Runtime.getRuntime().removeShutdownHook(hook));
            }
        }
        RpcEndpointRefFactory factory = RpcEndpointRefFactory.getInstance();
        for (Map.Entry<EndpointRefID, RpcEndpointRef> entry : rpcRefs().entrySet()) {
            if (refs.get(entry.getKey()) != entry.getValue()) {
                cleanup.add(() -> {
                    try {
                        entry.getValue().close();
                    } finally {
                        factory.invalidateRef(entry.getKey());
                    }
                });
            }
        }
        for (Map.Entry<Object, FileSystem> entry : uniqueFileSystems().entrySet()) {
            if (files.get(entry.getKey()) != entry.getValue()) {
                cleanup.add(entry.getValue()::close);
            }
        }
        Exception failure = null;
        for (AutoCloseable action : cleanup) {
            try {
                action.close();
            } catch (Exception error) {
                if (failure == null) {
                    failure = error;
                } else {
                    failure.addSuppressed(error);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private static Object field(Object owner, Class<?> type, String name) throws Exception {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(owner);
    }

    private static void closeChannels(EventLoopGroup group, int port) throws Exception {
        if (group == null || port == 0) {
            return;
        }
        for (EventExecutor loop : group) {
            if (loop.isShuttingDown()) {
                continue;
            }
            List<Channel> channels = loop.inEventLoop() ? registeredChannels(loop)
                : loop.submit(() -> registeredChannels(loop)).syncUninterruptibly().getNow();
            for (Channel channel : channels) {
                if ((channel instanceof io.netty.channel.socket.SocketChannel
                    || channel instanceof io.netty.channel.socket.ServerSocketChannel)
                    && channel.localAddress() instanceof InetSocketAddress
                    && ((InetSocketAddress) channel.localAddress()).getPort() == port) {
                    channel.close().syncUninterruptibly();
                }
            }
        }
    }

    private static List<Channel> registeredChannels(EventExecutor loop) throws Exception {
        List<Channel> result = new ArrayList<>();
        if (loop.getClass().getName().equals("io.netty.channel.epoll.EpollEventLoop")) {
            for (Object channel : ((Map<?, ?>) field(loop, loop.getClass(), "channels")).values()) {
                result.add((Channel) channel);
            }
        } else if (loop.getClass().getName().equals("io.netty.channel.nio.NioEventLoop")) {
            Selector selector = (Selector) field(loop, loop.getClass(), "unwrappedSelector");
            for (SelectionKey key : selector.keys()) {
                if (key.attachment() instanceof Channel) {
                    result.add((Channel) key.attachment());
                }
            }
        } else {
            throw new IllegalStateException("Unsupported Local Mode event loop: " + loop.getClass().getName());
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private static Map<Object, FileSystem> uniqueFileSystems() throws Exception {
        Object cache = field(null, FileSystem.class, "CACHE");
        Map<Object, FileSystem> result = new HashMap<>();
        synchronized (cache) {
            Map<Object, FileSystem> cached = (Map<Object, FileSystem>) field(cache, cache.getClass(), "map");
            for (Map.Entry<Object, FileSystem> entry : cached.entrySet()) {
                if (((Number) field(entry.getKey(), entry.getKey().getClass(), "unique")).longValue() != 0) {
                    result.put(entry.getKey(), entry.getValue());
                }
            }
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private static Map<EndpointRefID, RpcEndpointRef> rpcRefs() throws Exception {
        RpcEndpointRefFactory factory = RpcEndpointRefFactory.getInstance();
        return factory == null ? Collections.emptyMap()
            : new HashMap<>((Map<EndpointRefID, RpcEndpointRef>) field(factory, factory.getClass(), "endpointRefMap"));
    }

    @SuppressWarnings("unchecked")
    private static Set<Thread> shutdownHooks() throws Exception {
        Class<?> type = Class.forName("java.lang.ApplicationShutdownHooks");
        Set<Thread> result = Collections.newSetFromMap(new IdentityHashMap<>());
        synchronized (type) {
            result.addAll(((Map<Thread, Thread>) field(null, type, "hooks")).keySet());
        }
        return result;
    }
}
