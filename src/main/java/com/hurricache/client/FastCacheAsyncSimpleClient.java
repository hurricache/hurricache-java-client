package com.hurricache.client;

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import com.google.protobuf.UnsafeByteOperations;
import com.hurricache.client.intf.HurriCacheClientInterface;
import com.hurricache.utils.ClientSendTimeInterceptor;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.MoveEndpoint;
import com.hurricache.client.intf.MoveResult;
import com.hurricache.client.intf.OrderedPayload;
import com.hurricache.client.intf.OrderedVariant;
import com.hurricache.client.intf.Payload;
import com.hurricache.client.intf.Variant;
import com.hurricache.grpc.AddToRequest;
import com.hurricache.grpc.AddToValRequest;
import com.hurricache.grpc.AtomicCas;
import com.hurricache.grpc.AtomicCasRes;
import com.hurricache.grpc.BinaryPayload;
import com.hurricache.grpc.BoolResponse;
import com.hurricache.grpc.ContainerGetRequest;
import com.hurricache.grpc.ContainerType;
import com.hurricache.grpc.CreateContainerRequest;
import com.hurricache.grpc.CreateRequest;
import com.hurricache.grpc.GetRequest;
import com.hurricache.grpc.HurriCacheGrpcServiceGrpc;
import com.hurricache.grpc.IntResponse;
import com.hurricache.grpc.Key;
import com.hurricache.grpc.KeyBinaryPayload;
import com.hurricache.grpc.KeyHint;
import com.hurricache.grpc.KeyPositionRequest;
import com.hurricache.grpc.LockRequest;
import com.hurricache.grpc.LockResponse;
import com.hurricache.grpc.LockStatus;
import com.hurricache.grpc.LockType;
import com.hurricache.grpc.ExchangeRequest;
import com.hurricache.grpc.MoveResponse;
import com.hurricache.grpc.OrderedKey;
import com.hurricache.grpc.OrderedValue;
import com.hurricache.grpc.RemoveFromContainerRequest;
import com.hurricache.grpc.TtlRequest;
import com.hurricache.grpc.UnLockRequest;
import com.hurricache.grpc.UnlockResponse;
import com.hurricache.grpc.UpdateContainerRequest;
import com.hurricache.grpc.UpdateValueResponse;
import com.hurricache.grpc.UpdateRequest;
import com.hurricache.grpc.Value;
import com.hurricache.grpc.ValueResponse;
import com.hurricache.grpc.ValueType;
import com.hurricache.utils.CompletableFutureObserver;
import com.hurricache.utils.CompressionUtils;
import com.hurricache.utils.DecompressingVariantObserver;
import com.hurricache.utils.StreamBatchMapVariantObserver;
import com.hurricache.utils.StreamBatchOrderedMapVariantObserver;
import com.hurricache.utils.StreamBatchOrderedObserver;
import com.hurricache.utils.StreamBatchUnorderedObserver;
import com.hurricache.utils.StreamBatchVariantObserver;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.channel.ChannelOption;
import io.grpc.netty.shaded.io.netty.channel.EventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.epoll.Epoll;

import io.grpc.netty.shaded.io.netty.channel.epoll.EpollEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.epoll.EpollSocketChannel;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

import static com.hurricache.client.KeyValueUtils.buildAtomicCreateRequest;
import static com.hurricache.client.KeyValueUtils.buildGetReq;
import static com.hurricache.client.KeyValueUtils.buildKey;
import static com.hurricache.client.KeyValueUtils.buildValueFromVariantCompressed;
import static com.hurricache.client.KeyValueUtils.toVariant;

public class FastCacheAsyncSimpleClient implements HurriCacheClientInterface {

    private final HurriCacheGrpcServiceGrpc.HurriCacheGrpcServiceStub asyncStub;
    private final ManagedChannel channel;
    private final int defaultClientId;
    private final Duration defaultTimeout;
    private final int defaultCompressionThreshold;
    private final String target;
    private final boolean ownedChannel;
    private final ExecutorService customExecutor = Executors.newWorkStealingPool();
    private final EventLoopGroup eventLoopGroup ;

    public FastCacheAsyncSimpleClient(String host,
                                      int port,
                                      int defaultClientId,
                                      Duration timeout,
                                      int defaultCompressionThreshold) {
        this(host, port, defaultClientId, timeout, defaultCompressionThreshold, null);
    }

    public FastCacheAsyncSimpleClient(String host,
                                      int port,
                                      int defaultClientId,
                                      Duration timeout,
                                      int defaultCompressionThreshold,
                                      TlsConfig tls) {
        NettyChannelBuilder nettyChannelBuilder = NettyChannelBuilder.forAddress(host, port)
                .flowControlWindow(4 * 1024 * 1024)
                .maxInboundMessageSize(64 * 1024 * 1024)
                .executor(customExecutor).withOption(ChannelOption.TCP_NODELAY, true);
        if (tls != null) {
            tls.applyTo(nettyChannelBuilder);
        } else {
            nettyChannelBuilder.usePlaintext();
        }
        if (Epoll.isAvailable()){
            eventLoopGroup = new EpollEventLoopGroup(0, new ThreadFactory() {
                @Override
                public Thread newThread(Runnable r) {
                    Thread thread = new Thread(r);
                    thread.setDaemon(true);
                    return thread;
                }
            });
   nettyChannelBuilder.eventLoopGroup(eventLoopGroup).channelType(EpollSocketChannel.class);
        } else {
            eventLoopGroup= null;
        }
        this.channel = nettyChannelBuilder.build();
        this.asyncStub = HurriCacheGrpcServiceGrpc.newStub(ClientInterceptors.intercept(channel, ClientSendTimeInterceptor.INSTANCE));
        this.defaultClientId = defaultClientId;
        this.defaultTimeout = timeout;
        this.defaultCompressionThreshold = defaultCompressionThreshold;
        this.target = host + ":" + port;
        this.ownedChannel = true;
    }

    public FastCacheAsyncSimpleClient(String host, int port, int defaultClientId, Duration timeout) {
        this(host, port, defaultClientId, timeout, DEFAULT_COMPRESSION_THRESHOLD);
    }

    public FastCacheAsyncSimpleClient(String host, int port, int clientId) {
        this(host, port, clientId, Duration.ofSeconds(1));
    }

    public FastCacheAsyncSimpleClient(String host, int port) {
        this(host, port, 0, Duration.ofSeconds(1));
    }

    public FastCacheAsyncSimpleClient(String host, int port, Duration duration) {
        this(host, port, 0, duration);
    }

    public FastCacheAsyncSimpleClient(ManagedChannel channel) {
        this(channel, 0);
    }

    public FastCacheAsyncSimpleClient(ManagedChannel channel, int clientId) {
        this(channel, clientId, Duration.ofSeconds(1));
    }

    public FastCacheAsyncSimpleClient(ManagedChannel channel, int defaultClientId, Duration duration) {
        this(channel, defaultClientId, duration, DEFAULT_COMPRESSION_THRESHOLD);
    }

    public FastCacheAsyncSimpleClient(ManagedChannel channel,
                                      int defaultClientId,
                                      Duration duration,
                                      int defaultCompressionThreshold) {
        this(channel, defaultClientId, duration, defaultCompressionThreshold, false);
    }

    public FastCacheAsyncSimpleClient(ManagedChannel channel,
                                      int defaultClientId,
                                      Duration duration,
                                      int defaultCompressionThreshold,
                                      boolean ownedChannel) {
        this(channel, channel.authority(), defaultClientId, duration, defaultCompressionThreshold, ownedChannel);
    }

    // Канал с явным target: authority() может быть перекрыта (overrideAuthority при TLS
    // с serverName), но target должен идентифицировать ноду — equals/hashCode построены на нём,
    // иначе разные ноды "сливаются" в HashSet и их каналы не shutdown'ятся.
    public FastCacheAsyncSimpleClient(ManagedChannel channel,
                                      String target,
                                      int defaultClientId,
                                      Duration duration,
                                      int defaultCompressionThreshold,
                                      boolean ownedChannel) {
        this.channel = channel;
        this.asyncStub = HurriCacheGrpcServiceGrpc.newStub(ClientInterceptors.intercept(channel, ClientSendTimeInterceptor.INSTANCE));
        this.defaultClientId = defaultClientId;
        this.defaultTimeout = duration;
        this.defaultCompressionThreshold = defaultCompressionThreshold;
        this.target = target;
        this.ownedChannel = ownedChannel;
        eventLoopGroup= null;

    }

    @Override
    public String toString() {
        return "FastCacheAsyncSimpleClient{" + "target='" + target + '\'' + '}';
    }

    @Override
    public String getTarget() {
        return target;
    }

    @Override
    public int getDefaultClientId() {
        return defaultClientId;
    }

    @Override
    public Duration getDefaultTimeout() {
        return defaultTimeout;
    }

    @Override
    public int getDefaultCompressionThreshold() {
        return defaultCompressionThreshold;
    }

    // =========================================================================
    // TTL MANAGEMENT
    // =========================================================================

    /**
     * ttl — relative milliseconds from now; a negative value means "persist"
     * (sent on the wire as UINT64_MAX = remove TTL, key never expires).
     * Positive values are converted to an absolute expiration timestamp.
     */
    @Override
    public CompletableFuture<Boolean> setTtl(byte[] key, KeyHintData hint, long ttl, int clientId, Duration timeout) {
        CompletableFuture<Boolean> future = new CompletableFuture<>();
        TtlRequest request = TtlRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setTtl(ttl > 0 ? System.currentTimeMillis() + ttl  : 0 )
                .build();
        getStub(timeout).setTtl(request, new CompletableFutureObserver<>(future, BoolResponse::getValue));
        return future;
    }

    @Override
    public CompletableFuture<Long> getTtl(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        GetRequest ttlRequest = GetRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .build();
        getStub(timeout).getTtl(ttlRequest,
                                new CompletableFutureObserver<>(future,
                                                                item -> item.hasTtl()
                                                                        ? item.getTtl() - System.currentTimeMillis()
                                                                        : -1L));
        return future;
    }

    // =========================================================================
    // KEY-VALUE OPERATIONS
    // =========================================================================

    @Override
    public CompletableFuture<Variant> pop(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        GetRequest request = GetRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .build();
        getStub(timeout).getAndDeleteValue(request, new CompletableFutureObserver<>(future, KeyValueUtils::toVariant));
        return future;
    }

    @Override
    public CompletableFuture<KeyHintData> create(byte[] key,
                                                 KeyHintData hint,
                                                 Variant value,
                                                 Duration ttl,
                                                 int clientId,
                                                 Duration timeout) {
        CompletableFuture<KeyHintData> future = new CompletableFuture<>();
        CreateRequest.Builder builder = CreateRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()));

        Value.Builder valueBuilder = buildValueFromVariantCompressed(value, getDefaultCompressionThreshold());

        if (ttl != null && !ttl.isZero()) {
            valueBuilder.setTtl(System.currentTimeMillis() + ttl.toMillis());
        }
        builder.setValue(valueBuilder);
        getStub(timeout).createKeyValue(builder.build(), new CompletableFutureObserver<>(future, keyHintResponse -> {
            KeyHint keyHint = keyHintResponse.getKeyHint();
            return KeyHintData.of(keyHint.getStrongHash(), keyHint.getWeakHash(), keyHintResponse.getRelayed());
        }));
        return future;
    }

    @Override
    public CompletableFuture<Variant> get(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        getStub(timeout).getValue(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                  new CompletableFutureObserver<>(future, KeyValueUtils::toVariant));
        return future;
    }

    @Override
    public CompletableFuture<Variant> replace(byte[] key,
                                              KeyHintData hint,
                                              Variant value,
                                              Duration ttl,
                                              int clientId,
                                              Duration timeout) {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        UpdateRequest.Builder builder = UpdateRequest.newBuilder()
                .setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()));

        Value.Builder valueBuilder = buildValueFromVariantCompressed(value, getDefaultCompressionThreshold());

        if (ttl != null && !ttl.isZero()) {
            valueBuilder.setTtl(System.currentTimeMillis() + ttl.toMillis());
        }
        builder.setValue(valueBuilder);
        getStub(timeout).updateValue(builder.build(), new CompletableFutureObserver<>(future, resp -> {
            if (resp.hasValue()) {
                return toVariant(resp);
            }
            return Variant.none();
        }));
        return future;
    }

    private void applyMoveSelector(ExchangeRequest.Builder builder, MoveEndpoint endpoint, boolean source, int clientId) {
        Object selector = endpoint.getSelector();
        if (selector == null) return;
        if (selector instanceof Byte || selector instanceof Short || selector instanceof Integer || selector instanceof Long) {
            long index = ((Number) selector).longValue();
            if (index < 0 && index != -1L) {
                throw new IllegalArgumentException("MOVE index must be non-negative or -1 for UINT64_MAX");
            }
            if (source) builder.setSrcIndex(index);
            else builder.setDstIndex(index);
            return;
        }
        if (selector instanceof OrderedPayload ordered) {
            long order = ordered.getOrder() == null ? 0 : ordered.getOrder();
            OrderedKey key = KeyValueUtils.createOrderedKey(ordered.getValue(), order, clientId,
                                                             getDefaultCompressionThreshold()).build();
            if (source) builder.setSrcContainerOrderedKey(key);
            else builder.setDstContainerOrderedKey(key);
            return;
        }
        byte[] raw = switch (selector) {
            case Payload payload -> payload.getValue();
            case byte[] bytes -> bytes;
            case String string -> string.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            default -> throw new IllegalArgumentException("Unsupported MOVE selector: " + selector.getClass());
        };
        Key key = KeyValueUtils.createUnorderedKey(raw, clientId, getDefaultCompressionThreshold()).build();
        if (source) builder.setSrcContainerKey(key);
        else builder.setDstContainerKey(key);
    }

    @Override
    public CompletableFuture<MoveResult> move(MoveEndpoint source, MoveEndpoint destination,
                                              boolean allowCrossPartition, boolean returnValue,
                                              int clientId, Duration timeout) {
        ExchangeRequest.Builder request = ExchangeRequest.newBuilder()
                .setSrcKey(KeyValueUtils.createUnorderedKey(source.getKey(), source.getHint(), clientId,
                                                            getDefaultCompressionThreshold()))
                .setDstKey(KeyValueUtils.createUnorderedKey(destination.getKey(), destination.getHint(), clientId,
                                                            getDefaultCompressionThreshold()))
                .setAllowCrossPartition(allowCrossPartition)
                .setReturnValue(returnValue);
        applyMoveSelector(request, source, true, clientId);
        applyMoveSelector(request, destination, false, clientId);

        CompletableFuture<MoveResult> future = new CompletableFuture<>();
        getStub(timeout).moveData(request.build(), new CompletableFutureObserver<>(future, (MoveResponse response) -> {
            Variant value = null;
            OrderedVariant orderedValue = null;
            if (response.hasValue()) {
                if (response.getValue().hasValueUnordered()) {
                    value = KeyValueUtils.toVariant(response.getValue());
                } else if (response.getValue().hasValueOrdered()) {
                    orderedValue = KeyValueUtils.toOrderedVariant(response.getValue().getValueOrdered());
                }
            }
            KeyHintData destinationHint = null;
            if (response.hasDestinationKeyHint()) {
                com.hurricache.grpc.KeyHint hint = response.getDestinationKeyHint();
                destinationHint = KeyHintData.of(hint.hasStrongHash() ? hint.getStrongHash() : null,
                                                 hint.hasWeakHash() ? hint.getWeakHash() : null);
            }
            return new MoveResult(response.getResult(), value, orderedValue,
                                  response.hasMessage() ? response.getMessage() : null, destinationHint);
        }));
        return future;
    }

    @Override
    public CompletableFuture<MoveResult> swap(MoveEndpoint source, MoveEndpoint destination,
                                              boolean allowCrossPartition, int clientId, Duration timeout) {
        ExchangeRequest.Builder request = ExchangeRequest.newBuilder()
                .setSrcKey(KeyValueUtils.createUnorderedKey(source.getKey(), source.getHint(), clientId,
                                                            getDefaultCompressionThreshold()))
                .setDstKey(KeyValueUtils.createUnorderedKey(destination.getKey(), destination.getHint(), clientId,
                                                            getDefaultCompressionThreshold()))
                .setAllowCrossPartition(allowCrossPartition);
        applyMoveSelector(request, source, true, clientId);
        applyMoveSelector(request, destination, false, clientId);

        CompletableFuture<MoveResult> future = new CompletableFuture<>();
        getStub(timeout).swapData(request.build(), new CompletableFutureObserver<>(future, (MoveResponse response) -> {
            KeyHintData destinationHint = null;
            if (response.hasDestinationKeyHint()) {
                com.hurricache.grpc.KeyHint hint = response.getDestinationKeyHint();
                destinationHint = KeyHintData.of(hint.hasStrongHash() ? hint.getStrongHash() : null,
                                                 hint.hasWeakHash() ? hint.getWeakHash() : null);
            }
            return new MoveResult(response.getResult(), null, null,
                                  response.hasMessage() ? response.getMessage() : null, destinationHint);
        }));
        return future;
    }

    @Override
    public CompletableFuture<Boolean> containsKey(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<Boolean> future = new CompletableFuture<>();
        getStub(timeout).existKey(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                  new CompletableFutureObserver<>(future, BoolResponse::getValue));
        return future;
    }

    @Override
    public CompletableFuture<Boolean> remove(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<Boolean> future = new CompletableFuture<>();
        getStub(timeout).remove(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                new CompletableFutureObserver<>(future, BoolResponse::getValue));
        return future;
    }

    // =========================================================================
    // CONTAINER CREATION (UNORDERED & ORDERED)
    // =========================================================================

    @Override
    public CompletableFuture<KeyHintData> createQueue(byte[] key,
                                                      KeyHintData keyHint,
                                                      List<Variant> initialValue,
                                                      Duration ttl,
                                                      int clientId,
                                                      Duration timeout) {
        return createUnorderedContainer(key, keyHint, initialValue, ContainerType.QUEUE, ttl, clientId, timeout);
    }

    @Override
    public CompletableFuture<KeyHintData> createList(byte[] key,
                                                     KeyHintData keyHint,
                                                     List<Variant> initialValue,
                                                     Duration ttl,
                                                     int clientId,
                                                     Duration timeout) {
        return createUnorderedContainer(key, keyHint, initialValue, ContainerType.LIST, ttl, clientId, timeout);
    }

    @Override
    public CompletableFuture<KeyHintData> createVector(byte[] key,
                                                       KeyHintData keyHint,
                                                       List<Variant> initialValue,
                                                       Duration ttl,
                                                       int clientId,
                                                       Duration timeout) {
        return createUnorderedContainer(key, keyHint, initialValue, ContainerType.VECTOR, ttl, clientId, timeout);
    }

    @Override
    public CompletableFuture<KeyHintData> createSet(byte[] key,
                                                    KeyHintData keyHint,
                                                    List<Variant> initialValue,
                                                    Duration ttl,
                                                    int clientId,
                                                    Duration timeout) {
        return createUnorderedContainer(key, keyHint, initialValue, ContainerType.SET, ttl, clientId, timeout);
    }

    private CompletableFuture<KeyHintData> createUnorderedContainer(byte[] key,
                                                                    KeyHintData keyHint,
                                                                    List<Variant> initialValue,
                                                                    ContainerType type,
                                                                    Duration ttl,
                                                                    int clientId,
                                                                    Duration timeout) {
        CreateContainerRequest.Builder builder = CreateContainerRequest.newBuilder();
        Key.Builder protoKey = KeyValueUtils.createUnorderedKey(key,
                                                                keyHint,
                                                                clientId,
                                                                getDefaultCompressionThreshold());
        builder.setKey(protoKey).setType(type);

        if (ttl != null && !ttl.isZero()) {
            builder.setTtl(System.currentTimeMillis() + ttl.toMillis());
        }

        if (initialValue != null) {
            for (Variant payload : initialValue) {
                Value.Builder compressedValue = buildValueFromVariantCompressed(payload,
                                                                                              getDefaultCompressionThreshold());
                builder.addValueUnordered(compressedValue);
            }
        }

        CompletableFuture<KeyHintData> createFuture = new CompletableFuture<>();
        getStub(timeout).createContainer(builder.build(),
                                         new CompletableFutureObserver<>(createFuture, keyHintResponse -> {
                                             KeyHint keyHint1 = keyHintResponse.getKeyHint();
                                             return KeyHintData.of(keyHint1.getStrongHash(),
                                                                   keyHint1.getWeakHash(),
                                                                   keyHintResponse.getRelayed());
                                         }));

        return createFuture;
    }

    @Override
    public CompletableFuture<KeyHintData> createOrderedSet(byte[] key,
                                                           KeyHintData keyHint,
                                                           List<OrderedVariant> initialValue,
                                                           Duration ttl,
                                                           int clientId,
                                                           Duration timeout) {
        CreateContainerRequest.Builder builder = CreateContainerRequest.newBuilder();
        Key protoKey = KeyValueUtils.createUnorderedKey(key, keyHint, clientId, getDefaultCompressionThreshold())
                .build();
        builder.setKey(protoKey).setType(ContainerType.ORDERED_SET);

        if (ttl != null && !ttl.isZero()) {
            builder.setTtl(System.currentTimeMillis() + ttl.toMillis());
        }

        if (initialValue != null) {
            for (OrderedVariant payload : initialValue) {
                OrderedValue orderedValue = KeyValueUtils.buildOrderedValueFromVariant(payload,
                                                                             ttl,
                                                                             getDefaultCompressionThreshold()).build();
                builder.addValueOrdered(orderedValue);
            }
        }

        CompletableFuture<KeyHintData> createFuture = new CompletableFuture<>();
        getStub(timeout).createContainer(builder.build(),
                                         new CompletableFutureObserver<>(createFuture, keyHintResponse -> {
                                             KeyHint keyHint1 = keyHintResponse.getKeyHint();
                                             return KeyHintData.of(keyHint1.getStrongHash(),
                                                                   keyHint1.getWeakHash(),
                                                                   keyHintResponse.getRelayed());
                                         }));
        return createFuture;
    }

    @Override
    public CompletableFuture<KeyHintData> createMap(byte[] key,
                                                    KeyHintData keyHint,
                                                    Map<Payload, Variant> initialValue,
                                                    Duration ttl,
                                                    int clientId,
                                                    Duration timeout) {
        CreateContainerRequest.Builder builder = CreateContainerRequest.newBuilder();
        if (ttl != null && !ttl.isZero()) {
            builder.setTtl(System.currentTimeMillis() + ttl.toMillis());
        }

        Key protoKey = KeyValueUtils.createUnorderedKey(key, keyHint, clientId, getDefaultCompressionThreshold())
                .build();
        builder.setKey(protoKey).setType(ContainerType.MAP);

        if (initialValue != null) {
            for (Map.Entry<Payload, Variant> entry : initialValue.entrySet()) {
                Key kVal = KeyValueUtils.createUnorderedKey(entry.getKey().getValue(),
                                                            clientId,
                                                            getDefaultCompressionThreshold()).build();
                Value.Builder vVal = buildValueFromVariantCompressed(entry.getValue(),
                                                                                   getDefaultCompressionThreshold());
                if (ttl != null && !ttl.isZero()) {
                    vVal.setTtl(System.currentTimeMillis() + ttl.toMillis());
                }
                builder.addKeyUnordered(kVal);
                builder.addValueUnordered(vVal);
            }
        }
        CompletableFuture<KeyHintData> createFuture = new CompletableFuture<>();
        getStub(timeout).createContainer(builder.build(),
                                         new CompletableFutureObserver<>(createFuture, keyHintResponse -> {
                                             KeyHint keyHint1 = keyHintResponse.getKeyHint();
                                             return KeyHintData.of(keyHint1.getStrongHash(),
                                                                   keyHint1.getWeakHash(),
                                                                   keyHintResponse.getRelayed());
                                         }));

        return createFuture;
    }

    public CompletableFuture<KeyHintData> createOrderedMap(byte[] key,
                                                           KeyHintData keyHint,
                                                           Map<OrderedPayload, Variant> initialValue,
                                                           Duration ttl,
                                                           int clientId,
                                                           Duration timeout) {
        CreateContainerRequest.Builder builder = CreateContainerRequest.newBuilder();
        if (ttl != null && !ttl.isZero()) {
            builder.setTtl(System.currentTimeMillis() + ttl.toMillis());
        }
        Key protoKey = KeyValueUtils.createUnorderedKey(key, keyHint, clientId, getDefaultCompressionThreshold())
                .build();
        builder.setKey(protoKey).setType(ContainerType.ORDERED_MAP);

        if (initialValue != null) {
            for (Map.Entry<OrderedPayload, Variant> entry : initialValue.entrySet()) {
                long order = entry.getKey().getOrder() != null
                             ? entry.getKey().getOrder()
                             : 0L;
                OrderedKey kVal = KeyValueUtils.createOrderedKey(entry.getKey().getValue(),
                                                                 order,
                                                                 clientId,
                                                                 getDefaultCompressionThreshold()).build();
                Value.Builder vVal = buildValueFromVariantCompressed(entry.getValue(),
                                                                                   getDefaultCompressionThreshold());
                if (ttl != null && !ttl.isZero()) {
                    vVal.setTtl(System.currentTimeMillis() + ttl.toMillis());
                }
                builder.addKeyOrdered(kVal);
                builder.addValueUnordered(vVal);
            }
        }

        CompletableFuture<KeyHintData> createFuture = new CompletableFuture<>();

        getStub(timeout).createContainer(builder.build(),
                                         new CompletableFutureObserver<>(createFuture, keyHintResponse -> {
                                             KeyHint keyHint1 = keyHintResponse.getKeyHint();
                                             return KeyHintData.of(keyHint1.getStrongHash(),
                                                                   keyHint1.getWeakHash(),
                                                                   keyHintResponse.getRelayed());
                                         }));
        return createFuture;
    }

    @Override
    public CompletableFuture<Variant> getElementWithWeight(byte[] key,
                                                           KeyHintData hint,
                                                           int pos,
                                                           int clientId,
                                                           Duration timeout) {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        KeyPositionRequest request = KeyPositionRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setPos(pos)
                .build();
        getStub(timeout).getElementAtPosition(request, new DecompressingVariantObserver(future));
        return future;
    }

    @Override
    public CompletableFuture<Variant> getAndRemoveElementWithWeight(byte[] key,
                                                                    KeyHintData hint,
                                                                    int pos,
                                                                    int clientId,
                                                                    Duration timeout) {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        KeyPositionRequest request = KeyPositionRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setPos(pos)
                .build();
        getStub(timeout).getAndDeleteElementAtPosition(request, new DecompressingVariantObserver(future));
        return future;
    }

    @Override
    public CompletableFuture<Integer> getSize(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<Integer> future = new CompletableFuture<>();
        getStub(timeout).getSize(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                 new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }

    @Override
    public CompletableFuture<Variant> popHead(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        getStub(timeout).getAndDeleteHead(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                          new DecompressingVariantObserver(future));
        return future;
    }

    @Override
    public CompletableFuture<Variant> peekHead(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        getStub(timeout).getHead(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                 new DecompressingVariantObserver(future));
        return future;
    }

    @Override
    public CompletableFuture<Variant> peekTail(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        getStub(timeout).getTail(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                 new DecompressingVariantObserver(future));
        return future;
    }

    @Override
    public CompletableFuture<Variant> getAt(byte[] key,
                                            KeyHintData hint,
                                            int pos,
                                            int clientId,
                                            Duration timeout) {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        KeyPositionRequest req = KeyPositionRequest.newBuilder()
                .setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setPos(pos)
                .build();
        getStub(timeout).getElementAtPosition(req, new DecompressingVariantObserver(future));
        return future;
    }

    // =========================================================================
    // STREAMING READ OPERATIONS
    // =========================================================================

    @Override
    public CompletableFuture<List<Variant>> getList(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<List<Variant>> future = new CompletableFuture<>();
        getStub(timeout).getContainer(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                      new StreamBatchVariantObserver(future));
        return future;
    }

    @Override
    public CompletableFuture<List<Variant>> getVector(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<List<Variant>> future = new CompletableFuture<>();
        getStub(timeout).getContainer(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                      new StreamBatchVariantObserver(future));
        return future;
    }

    @Override
    public CompletableFuture<List<Variant>> getSet(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<List<Variant>> future = new CompletableFuture<>();
        getStub(timeout).getContainer(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                      new StreamBatchVariantObserver(future));
        return future;
    }

    @Override
    public CompletableFuture<Map<Payload, Variant>> getMap(byte[] key,
                                                           KeyHintData hint,
                                                           int clientId,
                                                           Duration timeout) {
        CompletableFuture<Map<Payload, Variant>> future = new CompletableFuture<>();
        getStub(timeout).getContainer(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                      new StreamBatchMapVariantObserver(future));
        return future;
    }

    @Override
    public CompletableFuture<List<OrderedVariant>> getOrderedSet(byte[] key,
                                                                 KeyHintData hint,
                                                                 int clientId,
                                                                 Duration timeout) {
        CompletableFuture<List<OrderedVariant>> future = new CompletableFuture<>();
        getStub(timeout).getContainer(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                      new StreamBatchOrderedObserver(future));
        return future;
    }

    @Override
    public CompletableFuture<Map<OrderedPayload, Variant>> getOrderedMap(byte[] key,
                                                                         KeyHintData hint,
                                                                         int clientId,
                                                                         Duration timeout) {
        CompletableFuture<Map<OrderedPayload, Variant>> future = new CompletableFuture<>();
        getStub(timeout).getContainer(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                      new StreamBatchOrderedMapVariantObserver(future));
        return future;
    }

    @Override
    public CompletableFuture<List<Variant>> getRange(byte[] key,
                                                     KeyHintData hint,
                                                     ContainerType containerType,
                                                     int start,
                                                     int end,
                                                     int clientId,
                                                     Duration timeout) {
        KeyPositionRequest.Builder request = KeyPositionRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setPos(start)
                .setEnd(end);
        CompletableFuture<List<Variant>> rawFuture = new CompletableFuture<>();

        switch (containerType) {
            case LIST, VECTOR, SET, QUEUE -> getStub(timeout).getElementsInRange(request.setType(containerType).build(),
                                                                          new StreamBatchUnorderedObserver(rawFuture));
            default -> throw new IllegalArgumentException("Unsupported container type for stream operation: "
                                                          + containerType);
        }

        return rawFuture;
    }

    @Override
    public CompletableFuture<List<OrderedVariant>> getElementInRangeOrderedSet(byte[] key,
                                                                               KeyHintData hint,
                                                                               long startWeight,
                                                                               long endWeight,
                                                                               boolean reverse,
                                                                               int clientId,
                                                                               Duration timeout) {
        KeyPositionRequest request = KeyPositionRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setType(ContainerType.ORDERED_SET)
                .setPos(startWeight)
                .setEnd(endWeight)
                .setReverse(reverse)
                .build();

        CompletableFuture<List<OrderedVariant>> rawFuture = new CompletableFuture<>();
        getStub(timeout).getElementsInRange(request, new StreamBatchOrderedObserver(rawFuture));
        return rawFuture;
    }

    @Override
    public CompletableFuture<Map<OrderedPayload, Variant>> getElementInRangeOrderedMap(byte[] key,
                                                                                       KeyHintData hint,
                                                                                       long startWeight,
                                                                                       long endWeight,
                                                                                       boolean reverse,
                                                                                       int clientId,
                                                                                       Duration timeout) {
        KeyPositionRequest request = KeyPositionRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setType(ContainerType.ORDERED_MAP)
                .setPos(startWeight)
                .setEnd(endWeight)
                .setReverse(reverse)
                .build();

        CompletableFuture<Map<OrderedPayload, Variant>> rawFuture = new CompletableFuture<>();
        getStub(timeout).getElementsInRange(request, new StreamBatchOrderedMapVariantObserver(rawFuture));
        return rawFuture;
    }

    // =========================================================================
    // GET AND DELETE ELEMENTS IN RANGE
    // =========================================================================

    @Override
    public CompletableFuture<List<OrderedVariant>> getAndDeleteElementInRangeOrderedSet(byte[] key,
                                                                                        KeyHintData hint,
                                                                                        long startWeight,
                                                                                        long endWeight,
                                                                                        boolean reverse,
                                                                                        int clientId,
                                                                                        Duration timeout) {
        KeyPositionRequest.Builder builder = KeyPositionRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setType(ContainerType.ORDERED_SET)
                .setReverse(reverse);
        if (startWeight > 0) builder.setPos(startWeight);
        if (endWeight > 0) builder.setEnd(endWeight);

        CompletableFuture<List<OrderedVariant>> rawFuture = new CompletableFuture<>();
        getStub(timeout).getAndDeleteElementsInRange(builder.build(), new StreamBatchOrderedObserver(rawFuture));
        return rawFuture;
    }

    @Override
    public CompletableFuture<Map<OrderedPayload, Variant>> getAndDeleteElementInRangeOrderedMap(byte[] key,
                                                                                                KeyHintData hint,
                                                                                                long startWeight,
                                                                                                long endWeight,
                                                                                                boolean reverse,
                                                                                                int clientId,
                                                                                                Duration timeout) {
        KeyPositionRequest.Builder builder = KeyPositionRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setType(ContainerType.ORDERED_MAP)
                .setReverse(reverse);
        if (startWeight > 0) builder.setPos(startWeight);
        if (endWeight > 0) builder.setEnd(endWeight);

        CompletableFuture<Map<OrderedPayload, Variant>> rawFuture = new CompletableFuture<>();
        getStub(timeout).getAndDeleteElementsInRange(builder.build(), new StreamBatchOrderedMapVariantObserver(rawFuture));
        return rawFuture;
    }

    @Override
    public CompletableFuture<List<Variant>> getAndDeleteListElementsInRange(byte[] key,
                                                                            KeyHintData hint,
                                                                            long start,
                                                                            long end,
                                                                            boolean reverse,
                                                                            int clientId,
                                                                            Duration timeout) {
        KeyPositionRequest.Builder builder = KeyPositionRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setType(ContainerType.LIST)
                .setReverse(reverse);
        if (start > 0) builder.setPos(start);
        if (end > 0) builder.setEnd(end);

        CompletableFuture<List<Variant>> rawFuture = new CompletableFuture<>();
        getStub(timeout).getAndDeleteElementsInRange(builder.build(), new StreamBatchUnorderedObserver(rawFuture));
        return rawFuture;
    }

    @Override
    public CompletableFuture<List<Variant>> getAndDeleteVectorElementsInRange(byte[] key,
                                                                              KeyHintData hint,
                                                                              long start,
                                                                              long end,
                                                                              boolean reverse,
                                                                              int clientId,
                                                                              Duration timeout) {
        KeyPositionRequest.Builder builder = KeyPositionRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setType(ContainerType.VECTOR)
                .setReverse(reverse);
        if (start > 0) builder.setPos(start);
        if (end > 0) builder.setEnd(end);

        CompletableFuture<List<Variant>> rawFuture = new CompletableFuture<>();
        getStub(timeout).getAndDeleteElementsInRange(builder.build(), new StreamBatchUnorderedObserver(rawFuture));
        return rawFuture;
    }

    @Override
    public CompletableFuture<List<Variant>> getQueueElementsInRange(byte[] key,
                                                                    KeyHintData hint,
                                                                    long start,
                                                                    long end,
                                                                    boolean reverse,
                                                                    int clientId,
                                                                    Duration timeout) {
        KeyPositionRequest.Builder builder = KeyPositionRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setType(ContainerType.QUEUE)
                .setReverse(reverse);
        if (start > 0) builder.setPos(start);
        if (end >= 0) builder.setEnd(end); // end < 0 -> не шлём: сервер читает до хвоста

        CompletableFuture<List<Variant>> rawFuture = new CompletableFuture<>();
        getStub(timeout).getElementsInRange(builder.build(), new StreamBatchUnorderedObserver(rawFuture));
        return rawFuture;
    }

    @Override
    public CompletableFuture<List<Variant>> getAndDeleteQueueElementsInRange(byte[] key,
                                                                             KeyHintData hint,
                                                                             long start,
                                                                             long end,
                                                                             boolean reverse,
                                                                             int clientId,
                                                                             Duration timeout) {
        KeyPositionRequest.Builder builder = KeyPositionRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setType(ContainerType.QUEUE)
                .setReverse(reverse);
        if (start > 0) builder.setPos(start);
        if (end >= 0) builder.setEnd(end); // end < 0 -> не шлём: сервер удаляет до хвоста

        CompletableFuture<List<Variant>> rawFuture = new CompletableFuture<>();
        getStub(timeout).getAndDeleteElementsInRange(builder.build(), new StreamBatchUnorderedObserver(rawFuture));
        return rawFuture;
    }

    // =========================================================================
    // INSERTION OPERATIONS
    // =========================================================================

    @Override
    public CompletableFuture<Integer> addElementUnordered(byte[] key,
                                                          KeyHintData hint,
                                                          List<Variant> data,
                                                          int clientId,
                                                          Duration timeout) {
        if (data == null || data.isEmpty()) {
            return CompletableFuture.completedFuture(0);
        }
        Key protoKey = buildKey(key, hint, clientId, getDefaultCompressionThreshold());
        AddToRequest.Builder builder = AddToRequest.newBuilder().setKey(protoKey).setPos(-1);

        for (Variant datum : data) {
            builder.addValueUnordered(buildValueFromVariantCompressed(datum,
                                                                      getDefaultCompressionThreshold()));
        }

        CompletableFuture<Integer> future = new CompletableFuture<>();
        getStub(timeout).addElement(builder.build(), new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }

    @Override
    public CompletableFuture<Integer> addElementWithWeight(byte[] key,
                                                           KeyHintData hint,
                                                           List<OrderedVariant> data,
                                                           int clientId,
                                                           Duration timeout) {
        if (data == null || data.isEmpty()) {
            return CompletableFuture.completedFuture(0);
        }
        AddToRequest.Builder builder = AddToRequest.newBuilder()
                .setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()));
        for (OrderedVariant datum : data) {
            OrderedValue.Builder compressedValue = KeyValueUtils.buildOrderedValueFromVariant(datum,
                                                                                    Duration.ZERO,
                                                                                    getDefaultCompressionThreshold());
            builder.addValueOrdered(compressedValue);
        }

        CompletableFuture<Integer> chunkFuture = new CompletableFuture<>();

        getStub(timeout).addElement(builder.build(),
                                    new CompletableFutureObserver<>(chunkFuture, IntResponse::getSize));
        return chunkFuture;
    }

    @Override
    public CompletableFuture<Integer> pushTail(byte[] key,
                                               KeyHintData hint,
                                               List<Variant> data,
                                               int clientId,
                                               Duration timeout) {
        if (data == null || data.isEmpty()) {
            return CompletableFuture.completedFuture(0);
        }
        Key protoKey = buildKey(key, hint, clientId, getDefaultCompressionThreshold());
        AddToRequest.Builder builder = AddToRequest.newBuilder().setKey(protoKey);

        for (Variant datum : data) {
            builder.addValueUnordered(buildValueFromVariantCompressed(datum,
                                                                      getDefaultCompressionThreshold()));
        }

        CompletableFuture<Integer> future = new CompletableFuture<>();
        getStub(timeout).addElementToTail(builder.build(),
                                          new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }

    @Override
    public CompletableFuture<Integer> pushHead(byte[] key,
                                               KeyHintData hint,
                                               List<Variant> data,
                                               int clientId,
                                               Duration timeout) {
        if (data == null || data.isEmpty()) {
            return CompletableFuture.completedFuture(0);
        }
        Key protoKey = buildKey(key, hint, clientId, getDefaultCompressionThreshold());
        AddToRequest.Builder builder = AddToRequest.newBuilder().setKey(protoKey);

        for (Variant datum : data) {
            builder.addValueUnordered(buildValueFromVariantCompressed(datum,
                                                                      getDefaultCompressionThreshold()));
        }

        CompletableFuture<Integer> future = new CompletableFuture<>();
        getStub(timeout).addElementToHead(builder.build(),
                                          new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }

    @Override
    public CompletableFuture<Integer> insertAt(byte[] key,
                                               KeyHintData hint,
                                               List<Variant> data,
                                               int pos,
                                               int clientId,
                                               Duration timeout) {
        if (data == null || data.isEmpty()) {
            return CompletableFuture.completedFuture(0);
        }
        Key protoKey = buildKey(key, hint, clientId, getDefaultCompressionThreshold());
        AddToRequest.Builder builder = AddToRequest.newBuilder().setKey(protoKey).setPos(pos);

        for (Variant datum : data) {
            builder.addValueUnordered(buildValueFromVariantCompressed(datum,
                                                                      getDefaultCompressionThreshold()));
        }

        CompletableFuture<Integer> future = new CompletableFuture<>();
        getStub(timeout).addElement(builder.build(), new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }

    @Override
    public CompletableFuture<Integer> insertBefore(byte[] key,
                                                   KeyHintData hint,
                                                   List<Variant> data,
                                                   Variant pivot,
                                                   int clientId,
                                                   Duration timeout) {
        if (data == null || data.isEmpty()) {
            return CompletableFuture.completedFuture(0);
        }
        CompletableFuture<Integer> future = new CompletableFuture<>();
        AddToValRequest.Builder builder = AddToValRequest.newBuilder();
        builder.setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()));
        builder.setIsBefore(true);
        data.forEach(element -> builder.addValue(buildValueFromVariantCompressed(element,
                                                                                 getDefaultCompressionThreshold())
                                                         .build()));
        builder.setPos(buildValueFromVariantCompressed(pivot, getDefaultCompressionThreshold()).build());
        getStub(timeout).addElementToPositionByValue(builder.build(),
                                                     new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }

    @Override
    public CompletableFuture<Integer> insertAfter(byte[] key,
                                                  KeyHintData hint,
                                                  List<Variant> data,
                                                  Variant pivot,
                                                  int clientId,
                                                  Duration timeout) {
        if (data == null || data.isEmpty()) {
            return CompletableFuture.completedFuture(0);
        }
        CompletableFuture<Integer> future = new CompletableFuture<>();
        AddToValRequest.Builder builder = AddToValRequest.newBuilder();
        builder.setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()));
        builder.setIsBefore(false);
        data.forEach(element -> builder.addValue(buildValueFromVariantCompressed(element,
                                                                                 getDefaultCompressionThreshold())
                                                         .build()));
        builder.setPos(buildValueFromVariantCompressed(pivot, getDefaultCompressionThreshold()).build());
        getStub(timeout).addElementToPositionByValue(builder.build(),
                                                     new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }

    // =========================================================================
    // POP & DELETION OPERATIONS
    // =========================================================================

    @Override
    public CompletableFuture<Variant> popTail(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        getStub(timeout).getAndDeleteTail(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                          new DecompressingVariantObserver(future));
        return future;
    }

    @Override
    public CompletableFuture<Variant> popAt(byte[] key,
                                            KeyHintData hint,
                                            int pos,
                                            int clientId,
                                            Duration timeout) {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        KeyPositionRequest request = KeyPositionRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setPos(pos)
                .build();
        getStub(timeout).getAndDeleteElementAtPosition(request, new DecompressingVariantObserver(future));
        return future;
    }

    @Override
    public CompletableFuture<Integer> deleteTail(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<Integer> future = new CompletableFuture<>();
        getStub(timeout).deleteTail(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                    new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }

    @Override
    public CompletableFuture<Integer> deleteHead(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<Integer> future = new CompletableFuture<>();
        getStub(timeout).deleteHead(buildGetReq(key, hint, clientId, getDefaultCompressionThreshold()),
                                    new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }

    @Override
    public CompletableFuture<Integer> removeAt(byte[] key,
                                               KeyHintData hint,
                                               long pos,
                                               long endPos,
                                               int clientId,
                                               Duration timeout) {
        CompletableFuture<Integer> future = new CompletableFuture<>();
        KeyPositionRequest.Builder builder = KeyPositionRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setPos(pos);
        if (endPos > pos) {
            builder.setEnd(endPos);
        }
        getStub(timeout).deleteElementAtPosition(builder.build(),
                                                 new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }

    @Override
    public CompletableFuture<Integer> removeFromContainerByKeyAndValue(byte[] key,
                                                                       KeyHintData hint,
                                                                       List<Payload> keys,
                                                                       List<Variant> values,
                                                                       int clientId,
                                                                       Duration timeout) {
        CompletableFuture<Integer> future = new CompletableFuture<>();
        RemoveFromContainerRequest.Builder builder = RemoveFromContainerRequest.newBuilder()
                .setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()));

        if (values != null) {
            for (Variant val : values) {
                builder.addValues(buildValueFromVariantCompressed(val, getDefaultCompressionThreshold()));
            }
        }

        if (keys != null) {
            for (Payload k : keys) {
                builder.addKeys(KeyValueUtils.createUnorderedKey(k.getValue(),
                                                                 clientId,
                                                                 getDefaultCompressionThreshold()).build());
            }
        }

        getStub(timeout).deleteFromContainerByKeyValue(builder.build(),
                                                       new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }



    @Override
    public CompletableFuture<Integer> removeFromContainerByKey(byte[] key,
                                                               KeyHintData hint,
                                                               Payload containerKey,
                                                               int clientId,
                                                               Duration timeout) {
        CompletableFuture<Integer> future = new CompletableFuture<>();
        ContainerGetRequest.Builder builder = ContainerGetRequest.newBuilder()
                .setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()));

        builder.setElementKey(KeyValueUtils.createUnorderedKey(containerKey.getValue(), clientId, getDefaultCompressionThreshold())
                                      .build());

        getStub(timeout).deleteFromContainerByKey(builder.build(),
                                                       new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }

    @Override
    public CompletableFuture<Integer> removeFromContainerByKey(byte[] key,
                                                               KeyHintData hint,
                                                               Variant containerKey,
                                                               int clientId,
                                                               Duration timeout) {
        CompletableFuture<Integer> future = new CompletableFuture<>();
        ContainerGetRequest.Builder builder = ContainerGetRequest.newBuilder()
                .setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()));

        builder.setElementKey(KeyValueUtils.createUnorderedKey(containerKey.bytesValue(), clientId, getDefaultCompressionThreshold())
                                      .build());

        getStub(timeout).deleteFromContainerByKey(builder.build(),
                                                       new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }


    // =========================================================================
    // LOCKING OPERATIONS
    // =========================================================================

    @Override
    public CompletableFuture<LockStatus> lock(byte[] key,
                                              KeyHintData hint,
                                              LockType type,
                                              int clientId,
                                              Duration duration,
                                              Duration timeout) {
        CompletableFuture<LockStatus> future = new CompletableFuture<>();
        LockRequest.Builder req = LockRequest.newBuilder()
                .setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setLockType(type)
                .setClientId(clientId);
        if (duration != null && !duration.isZero()) {
            req.setLockDuration((int) (TimeUnit.MILLISECONDS.toSeconds(System.currentTimeMillis()
                                                                       + duration.toMillis())));
        }

        getStub(timeout).lockObject(req.build(), new CompletableFutureObserver<>(future, LockResponse::getResult));
        return future;
    }

    @Override
    public CompletableFuture<LockStatus> unlock(byte[] key, KeyHintData hint, int clientId, Duration timeout) {
        CompletableFuture<LockStatus> future = new CompletableFuture<>();
        UnLockRequest req = UnLockRequest.newBuilder()
                .setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setClientId(clientId)
                .build();
        getStub(timeout).unlockObject(req, new CompletableFutureObserver<>(future, UnlockResponse::getResult));
        return future;
    }

    // =========================================================================
    // ATOMIC OPERATIONS
    // =========================================================================

    @Override
    public CompletableFuture<Number> exchange(byte[] key,
                                              KeyHintData hint,
                                              long value,
                                              Duration ttl,
                                              int clientId,
                                              Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicExchange(buildAtomicCreateRequest(key,
                                                                    hint,
                                                                    value,
                                                                    ttl,
                                                                    clientId,
                                                                    getDefaultCompressionThreshold()),
                                        new CompletableFutureObserver<>(future,
                                                                        resp -> KeyValueUtils.toVariant(resp)
                                                                                .numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Number> exchange(byte[] key,
                                              KeyHintData hint,
                                              double value,
                                              Duration ttl,
                                              int clientId,
                                              Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicExchange(buildAtomicCreateRequest(key,
                                                                    hint,
                                                                    value,
                                                                    ttl,
                                                                    clientId,
                                                                    getDefaultCompressionThreshold()),
                                        new CompletableFutureObserver<>(future,
                                                                        resp -> KeyValueUtils.toVariant(resp)
                                                                                .numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Number> add(byte[] key,
                                         KeyHintData hint,
                                         long delta,
                                         Duration ttl,
                                         int clientId,
                                         Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicAdd(buildAtomicCreateRequest(key,
                                                               hint,
                                                               delta,
                                                               ttl,
                                                               clientId,
                                                               getDefaultCompressionThreshold()),
                                   new CompletableFutureObserver<>(future,
                                                                   resp -> KeyValueUtils.toVariant(resp)
                                                                           .numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Number> add(byte[] key,
                                         KeyHintData hint,
                                         double delta,
                                         Duration ttl,
                                         int clientId,
                                         Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicAdd(buildAtomicCreateRequest(key,
                                                               hint,
                                                               delta,
                                                               ttl,
                                                               clientId,
                                                               getDefaultCompressionThreshold()),
                                   new CompletableFutureObserver<>(future,
                                                                   resp -> KeyValueUtils.toVariant(resp)
                                                                           .numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Number> sub(byte[] key,
                                         KeyHintData hint,
                                         long delta,
                                         Duration ttl,
                                         int clientId,
                                         Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicSub(buildAtomicCreateRequest(key,
                                                               hint,
                                                               delta,
                                                               ttl,
                                                               clientId,
                                                               getDefaultCompressionThreshold()),
                                   new CompletableFutureObserver<>(future,
                                                                   resp -> KeyValueUtils.toVariant(resp)
                                                                           .numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Number> sub(byte[] key,
                                         KeyHintData hint,
                                         double delta,
                                         Duration ttl,
                                         int clientId,
                                         Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicSub(buildAtomicCreateRequest(key,
                                                               hint,
                                                               delta,
                                                               ttl,
                                                               clientId,
                                                               getDefaultCompressionThreshold()),
                                   new CompletableFutureObserver<>(future,
                                                                   resp -> KeyValueUtils.toVariant(resp)
                                                                           .numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Long> and(byte[] key,
                                       KeyHintData hint,
                                       long mask,
                                       Duration ttl,
                                       int clientId,
                                       Duration timeout) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        getStub(timeout).atomicAnd(buildAtomicCreateRequest(key,
                                                               hint,
                                                               mask,
                                                               ttl,
                                                               clientId,
                                                               getDefaultCompressionThreshold()),
                                   new CompletableFutureObserver<>(future, resp -> {
                                       Variant variant = KeyValueUtils.toVariant(resp);
                                       return variant.isNone()
                                              ? 0L
                                              : variant.longValue();
                                   }));
        return future;
    }

    @Override
    public CompletableFuture<Long> or(byte[] key,
                                      KeyHintData hint,
                                      long mask,
                                      Duration ttl,
                                      int clientId,
                                      Duration timeout) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        getStub(timeout).atomicOr(buildAtomicCreateRequest(key,
                                                              hint,
                                                              mask,
                                                              ttl,
                                                              clientId,
                                                              getDefaultCompressionThreshold()),
                                  new CompletableFutureObserver<>(future, resp -> {
                                      Variant variant = KeyValueUtils.toVariant(resp);
                                      return variant.isNone()
                                             ? 0L
                                             : variant.longValue();
                                  }));
        return future;
    }

    @Override
    public CompletableFuture<Long> xor(byte[] key,
                                       KeyHintData hint,
                                       long mask,
                                       Duration ttl,
                                       int clientId,
                                       Duration timeout) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        getStub(timeout).atomicXor(buildAtomicCreateRequest(key,
                                                               hint,
                                                               mask,
                                                               ttl,
                                                               clientId,
                                                               getDefaultCompressionThreshold()),
                                   new CompletableFutureObserver<>(future, resp -> {
                                       Variant variant = KeyValueUtils.toVariant(resp);
                                       return variant.isNone()
                                              ? 0L
                                              : variant.longValue();
                                   }));
        return future;
    }

    @Override
    public CompletableFuture<AtomicCasRes> compareAndSet(byte[] key,
                                                         KeyHintData hint,
                                                         long expectedValue,
                                                         long newValue,
                                                         Duration ttl,
                                                         int clientId,
                                                         Duration timeout) {
        CompletableFuture<AtomicCasRes> future = new CompletableFuture<>();
        Value.Builder expectedBuilder = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setIntPayload(expectedValue))
                .setValueType(ValueType.INT);
        Value.Builder toSetBuilder = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setIntPayload(newValue))
                .setValueType(ValueType.INT);
        if (ttl != null && !ttl.isZero()) {
            toSetBuilder.setTtl(System.currentTimeMillis() + ttl.toMillis());
        }
        AtomicCas req = AtomicCas.newBuilder()
                .setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setExpected(expectedBuilder)
                .setToSet(toSetBuilder)
                .build();
        getStub(timeout).atomicCompareAndSet(req, new CompletableFutureObserver<>(future));
        return future;
    }

    @Override
    public CompletableFuture<AtomicCasRes> compareAndSet(byte[] key,
                                                         KeyHintData hint,
                                                         double expectedValue,
                                                         double newValue,
                                                         Duration ttl,
                                                         int clientId,
                                                         Duration timeout) {
        CompletableFuture<AtomicCasRes> future = new CompletableFuture<>();
        Value.Builder expectedBuilder = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setDoublePayload(expectedValue))
                .setValueType(ValueType.DOUBLE);
        Value.Builder toSetBuilder = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setDoublePayload(newValue))
                .setValueType(ValueType.DOUBLE);
        if (ttl != null && !ttl.isZero()) {
            toSetBuilder.setTtl(System.currentTimeMillis() + ttl.toMillis());
        }
        AtomicCas req = AtomicCas.newBuilder()
                .setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setExpected(expectedBuilder)
                .setToSet(toSetBuilder)
                .build();
        getStub(timeout).atomicCompareAndSet(req, new CompletableFutureObserver<>(future));
        return future;
    }

    // =========================================================================
    // CONTAINER ATOMICS
    // =========================================================================

    @Override
    public CompletableFuture<Number> exchangeInContainer(byte[] key, KeyHintData hint, byte[] containerKey,
                                                         long value, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicExchange(
                buildAtomicCreateRequest(key, hint, containerKey, value, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> KeyValueUtils.toVariant(resp).numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Number> exchangeInContainer(byte[] key, KeyHintData hint, byte[] containerKey,
                                                         double value, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicExchange(
                buildAtomicCreateRequest(key, hint, containerKey, value, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> KeyValueUtils.toVariant(resp).numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Number> exchangeInContainer(byte[] key, KeyHintData hint, long pos,
                                                         long value, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicExchange(
                buildAtomicCreateRequest(key, hint, pos, value, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> KeyValueUtils.toVariant(resp).numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Number> exchangeInContainer(byte[] key, KeyHintData hint, long pos,
                                                         double value, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicExchange(
                buildAtomicCreateRequest(key, hint, pos, value, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> KeyValueUtils.toVariant(resp).numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<AtomicCasRes> compareAndSetInContainer(byte[] key, KeyHintData hint, byte[] containerKey,
                                                                    long expectedValue, long newValue, int clientId,
                                                                    Duration timeout) {
        CompletableFuture<AtomicCasRes> future = new CompletableFuture<>();
        Value.Builder expectedBuilder = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setIntPayload(expectedValue))
                .setValueType(ValueType.INT);
        Value.Builder toSetBuilder = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setIntPayload(newValue))
                .setValueType(ValueType.INT);
        AtomicCas req = AtomicCas.newBuilder()
                .setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setElementKey(buildKey(containerKey, null, clientId, getDefaultCompressionThreshold()))
                .setExpected(expectedBuilder)
                .setToSet(toSetBuilder)
                .build();
        getStub(timeout).atomicCompareAndSet(req, new CompletableFutureObserver<>(future));
        return future;
    }

    @Override
    public CompletableFuture<AtomicCasRes> compareAndSetInContainer(byte[] key, KeyHintData hint, byte[] containerKey,
                                                                    double expectedValue, double newValue, int clientId,
                                                                    Duration timeout) {
        CompletableFuture<AtomicCasRes> future = new CompletableFuture<>();
        Value.Builder expectedBuilder = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setDoublePayload(expectedValue))
                .setValueType(ValueType.DOUBLE);
        Value.Builder toSetBuilder = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setDoublePayload(newValue))
                .setValueType(ValueType.DOUBLE);
        AtomicCas req = AtomicCas.newBuilder()
                .setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setElementKey(buildKey(containerKey, null, clientId, getDefaultCompressionThreshold()))
                .setExpected(expectedBuilder)
                .setToSet(toSetBuilder)
                .build();
        getStub(timeout).atomicCompareAndSet(req, new CompletableFutureObserver<>(future));
        return future;
    }

    @Override
    public CompletableFuture<AtomicCasRes> compareAndSetInContainer(byte[] key, KeyHintData hint, OrderedPayload orderedKey,
                                                                    long expectedValue, long newValue, int clientId,
                                                                    Duration timeout) {
        if (orderedKey == null || orderedKey.getOrder() == null) {
            throw new IllegalArgumentException("orderedKey must carry an order: a key may appear with multiple weights");
        }
        CompletableFuture<AtomicCasRes> future = new CompletableFuture<>();
        Value.Builder expectedBuilder = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setIntPayload(expectedValue))
                .setValueType(ValueType.INT);
        Value.Builder toSetBuilder = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setIntPayload(newValue))
                .setValueType(ValueType.INT);
        AtomicCas req = AtomicCas.newBuilder()
                .setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setOrderedElementKey(KeyValueUtils.createOrderedKey(orderedKey.getValue(), orderedKey.getOrder(),
                                                                     clientId, getDefaultCompressionThreshold()))
                .setExpected(expectedBuilder)
                .setToSet(toSetBuilder)
                .build();
        getStub(timeout).atomicCompareAndSet(req, new CompletableFutureObserver<>(future));
        return future;
    }

    @Override
    public CompletableFuture<AtomicCasRes> compareAndSetInContainer(byte[] key, KeyHintData hint, OrderedPayload orderedKey,
                                                                    double expectedValue, double newValue, int clientId,
                                                                    Duration timeout) {
        if (orderedKey == null || orderedKey.getOrder() == null) {
            throw new IllegalArgumentException("orderedKey must carry an order: a key may appear with multiple weights");
        }
        CompletableFuture<AtomicCasRes> future = new CompletableFuture<>();
        Value.Builder expectedBuilder = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setDoublePayload(expectedValue))
                .setValueType(ValueType.DOUBLE);
        Value.Builder toSetBuilder = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setDoublePayload(newValue))
                .setValueType(ValueType.DOUBLE);
        AtomicCas req = AtomicCas.newBuilder()
                .setKey(buildKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setOrderedElementKey(KeyValueUtils.createOrderedKey(orderedKey.getValue(), orderedKey.getOrder(),
                                                                     clientId, getDefaultCompressionThreshold()))
                .setExpected(expectedBuilder)
                .setToSet(toSetBuilder)
                .build();
        getStub(timeout).atomicCompareAndSet(req, new CompletableFutureObserver<>(future));
        return future;
    }

    @Override
    public CompletableFuture<Number> addInContainer(byte[] key, KeyHintData hint, byte[] containerKey,
                                                    long delta, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicAdd(
                buildAtomicCreateRequest(key, hint, containerKey, delta, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> KeyValueUtils.toVariant(resp).numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Number> addInContainer(byte[] key, KeyHintData hint, byte[] containerKey,
                                                    double delta, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicAdd(
                buildAtomicCreateRequest(key, hint, containerKey, delta, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> KeyValueUtils.toVariant(resp).numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Number> addInContainer(byte[] key, KeyHintData hint, long pos,
                                                    long delta, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicAdd(
                buildAtomicCreateRequest(key, hint, pos, delta, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> KeyValueUtils.toVariant(resp).numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Number> addInContainer(byte[] key, KeyHintData hint, long pos,
                                                    double delta, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicAdd(
                buildAtomicCreateRequest(key, hint, pos, delta, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> KeyValueUtils.toVariant(resp).numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Number> subInContainer(byte[] key, KeyHintData hint, byte[] containerKey,
                                                    long delta, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicSub(
                buildAtomicCreateRequest(key, hint, containerKey, delta, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> KeyValueUtils.toVariant(resp).numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Number> subInContainer(byte[] key, KeyHintData hint, byte[] containerKey,
                                                    double delta, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicSub(
                buildAtomicCreateRequest(key, hint, containerKey, delta, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> KeyValueUtils.toVariant(resp).numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Number> subInContainer(byte[] key, KeyHintData hint, long pos,
                                                    long delta, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicSub(
                buildAtomicCreateRequest(key, hint, pos, delta, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> KeyValueUtils.toVariant(resp).numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Number> subInContainer(byte[] key, KeyHintData hint, long pos,
                                                    double delta, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Number> future = new CompletableFuture<>();
        getStub(timeout).atomicSub(
                buildAtomicCreateRequest(key, hint, pos, delta, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> KeyValueUtils.toVariant(resp).numberValue()));
        return future;
    }

    @Override
    public CompletableFuture<Long> andInContainer(byte[] key, KeyHintData hint, byte[] containerKey,
                                                  long mask, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        getStub(timeout).atomicAnd(
                buildAtomicCreateRequest(key, hint, containerKey, mask, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> {
                    Variant variant = KeyValueUtils.toVariant(resp);
                    return variant.isNone() ? 0L : variant.longValue();
                }));
        return future;
    }

    @Override
    public CompletableFuture<Long> andInContainer(byte[] key, KeyHintData hint, long pos,
                                                  long mask, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        getStub(timeout).atomicAnd(
                buildAtomicCreateRequest(key, hint, pos, mask, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> {
                    Variant variant = KeyValueUtils.toVariant(resp);
                    return variant.isNone() ? 0L : variant.longValue();
                }));
        return future;
    }

    @Override
    public CompletableFuture<Long> orInContainer(byte[] key, KeyHintData hint, byte[] containerKey,
                                                 long mask, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        getStub(timeout).atomicOr(
                buildAtomicCreateRequest(key, hint, containerKey, mask, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> {
                    Variant variant = KeyValueUtils.toVariant(resp);
                    return variant.isNone() ? 0L : variant.longValue();
                }));
        return future;
    }

    @Override
    public CompletableFuture<Long> orInContainer(byte[] key, KeyHintData hint, long pos,
                                                 long mask, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        getStub(timeout).atomicOr(
                buildAtomicCreateRequest(key, hint, pos, mask, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> {
                    Variant variant = KeyValueUtils.toVariant(resp);
                    return variant.isNone() ? 0L : variant.longValue();
                }));
        return future;
    }

    @Override
    public CompletableFuture<Long> xorInContainer(byte[] key, KeyHintData hint, byte[] containerKey,
                                                  long mask, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        getStub(timeout).atomicXor(
                buildAtomicCreateRequest(key, hint, containerKey, mask, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> {
                    Variant variant = KeyValueUtils.toVariant(resp);
                    return variant.isNone() ? 0L : variant.longValue();
                }));
        return future;
    }

    @Override
    public CompletableFuture<Long> xorInContainer(byte[] key, KeyHintData hint, long pos,
                                                  long mask, Duration ttl, int clientId, Duration timeout) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        getStub(timeout).atomicXor(
                buildAtomicCreateRequest(key, hint, pos, mask, ttl, clientId, getDefaultCompressionThreshold()),
                new CompletableFutureObserver<>(future, resp -> {
                    Variant variant = KeyValueUtils.toVariant(resp);
                    return variant.isNone() ? 0L : variant.longValue();
                }));
        return future;
    }

    // =========================================================================
    // HELPER & UTILITY METHODS
    // =========================================================================

    private HurriCacheGrpcServiceGrpc.HurriCacheGrpcServiceStub getStub(Duration timeout) {
        Duration effectiveTimeout = (timeout == null || timeout.isZero()) ? defaultTimeout : timeout;
        if (effectiveTimeout == null || effectiveTimeout.isZero()) {
            return asyncStub;
        }
        return asyncStub.withDeadlineAfter(effectiveTimeout);
    }

    @Override
    public CompletableFuture<Variant> getInContainer(byte[] key,
                                                     KeyHintData hint,
                                                     byte[] elementKey,
                                                     int clientId,
                                                     Duration timeout) {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        ContainerGetRequest request = ContainerGetRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setElementKey(KeyValueUtils.createUnorderedKey(elementKey, null, clientId, null))
                .build();
        getStub(timeout).getValueInContainerByKey(request,
                                                  new CompletableFutureObserver<>(future, KeyValueUtils::toVariant));
        return future;
    }

    @Override
    public CompletableFuture<Variant> popInContainer(byte[] key,
                                                     KeyHintData hint,
                                                     byte[] elementKey,
                                                     int clientId,
                                                     Duration timeout) {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        ContainerGetRequest request = ContainerGetRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setElementKey(KeyValueUtils.createUnorderedKey(elementKey, null, clientId, null))
                .build();
        getStub(timeout).getAndDeleteValueInContainer(request,
                                                      new CompletableFutureObserver<>(future,
                                                                                      KeyValueUtils::toVariant));
        return future;
    }

    @Override
    public CompletableFuture<Boolean> containsKey(byte[] key,
                                                  KeyHintData hint,
                                                  byte[] elementKey,
                                                  int clientId,
                                                  Duration timeout) {
        CompletableFuture<Boolean> future = new CompletableFuture<>();
        ContainerGetRequest request = ContainerGetRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setElementKey(KeyValueUtils.createUnorderedKey(elementKey, null, clientId, null))
                .build();
        getStub(timeout).existInContainerByKey(request,
                                               new CompletableFutureObserver<>(future, BoolResponse::getValue));
        return future;
    }

    @Override
    public CompletableFuture<Variant> update(byte[] key,
                                             KeyHintData hint,
                                             byte[] elementKey,
                                             Variant value,
                                             int clientId,
                                             Duration timeout) {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        UpdateContainerRequest.Builder builder = UpdateContainerRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setElementKey(KeyValueUtils.createUnorderedKey(elementKey, null, clientId, null));
                //.setValue(buildValueFromVariant(value, null))

        Value.Builder valueBuilder = buildValueFromVariantCompressed(value, getDefaultCompressionThreshold());
        builder.setValue(valueBuilder);
        getStub(timeout).updateValueInContainer(builder.build(), new CompletableFutureObserver<>(future, resp -> {
            if (resp.hasValue()) {
                return toVariant(ValueResponse.newBuilder().setValueUnordered(resp.getValue()).build());
            }
            return Variant.none();
        }));
        return future;
    }

    @Override
    public CompletableFuture<Boolean> update(byte[] key,
                                             KeyHintData hint,
                                             OrderedPayload elementKey,
                                             long new_order,
                                             int clientId,
                                             Duration timeout) {
        if (elementKey == null || elementKey.getOrder() == null) {
            throw new IllegalArgumentException("elementKey must carry an order: a key may appear with multiple weights");
        }
        CompletableFuture<Boolean> future = new CompletableFuture<>();
        UpdateContainerRequest.Builder builder = UpdateContainerRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setOrderedElementKey(KeyValueUtils.createOrderedKey(elementKey.getValue(), elementKey.getOrder(),
                                                                     clientId, getDefaultCompressionThreshold()))
                .setNewOrder(new_order);
        getStub(timeout).updateValueInContainer(builder.build(),
                                                new CompletableFutureObserver<>(future, UpdateValueResponse::getResult));
        return future;
    }

    @Override
    public CompletableFuture<Boolean> incrementOrder(byte[] key,
                                                     KeyHintData hint,
                                                     OrderedPayload elementKey,
                                                     long delta,
                                                     int clientId,
                                                     Duration timeout) {
        if (elementKey == null || elementKey.getOrder() == null) {
            throw new IllegalArgumentException("elementKey must carry an order: a key may appear with multiple weights");
        }
        CompletableFuture<Boolean> future = new CompletableFuture<>();
        UpdateContainerRequest.Builder builder = UpdateContainerRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setOrderedElementKey(KeyValueUtils.createOrderedKey(elementKey.getValue(), elementKey.getOrder(),
                                                                     clientId, getDefaultCompressionThreshold()))
                .setDeltaOrder(delta);
        getStub(timeout).updateValueInContainer(builder.build(),
                                                new CompletableFutureObserver<>(future, UpdateValueResponse::getResult));
        return future;
    }

    @Override
    public CompletableFuture<Integer> remove(byte[] key,
                                             KeyHintData hint,
                                             byte[] elementKey,
                                             int clientId,
                                             Duration timeout) {
        CompletableFuture<Integer> future = new CompletableFuture<>();
        ContainerGetRequest request = ContainerGetRequest.newBuilder()
                .setKey(KeyValueUtils.createUnorderedKey(key, hint, clientId, getDefaultCompressionThreshold()))
                .setElementKey(KeyValueUtils.createUnorderedKey(elementKey, null, clientId, null))
                .build();
        getStub(timeout).deleteFromContainerByKey(request,
                                                  new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }

    @Override
    public CompletableFuture<Integer> putAll(byte[] key,
                                             KeyHintData hint,
                                             List<Payload> container_keys,
                                             List<Variant> container_values,
                                             int clientId,
                                             Duration timeout) {
        if (container_keys == null || container_keys.isEmpty()) {
            return CompletableFuture.completedFuture(0);
        }
        if (container_values == null || container_values.isEmpty()) {
            return CompletableFuture.completedFuture(0);
        }
        if (container_keys.size() != container_values.size()) {
            throw new IllegalArgumentException("container_keys and container_values must have the same size");
        }
        int size = Math.min(container_keys.size(), container_values.size());

        Key protoKey = buildKey(key, hint, clientId, getDefaultCompressionThreshold());
        AddToRequest.Builder builder = AddToRequest.newBuilder().setKey(protoKey);

        for (int i = 0; i < size; i++) {
            Payload payload = container_keys.get(i);
            Variant upayload = container_values.get(i);
            Key uk = Key.newBuilder()
                    .setPayload(KeyBinaryPayload.newBuilder()
                                        .setSize(payload.getValue().length)
                                        .setPayload(UnsafeByteOperations.unsafeWrap(payload.getValue()))
                                        .build())
                    .build();

            Value.Builder unorderedValueBuilder = buildValueFromVariantCompressed(upayload,
                                                                                                getDefaultCompressionThreshold());

            builder.addKeyUnordered(uk).addValueUnordered(unorderedValueBuilder);
        }
        builder.setType(ContainerType.MAP);
        CompletableFuture<Integer> future = new CompletableFuture<>();
        getStub(timeout).addElement(builder.build(), new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }

    @Override
    public CompletableFuture<Integer> addElementOrderedMap(byte[] key,
                                                           KeyHintData hint,
                                                           List<OrderedPayload> container_keys,
                                                           List<Variant> container_values,
                                                           int clientId,
                                                           Duration timeout) {
        if (container_keys == null || container_keys.isEmpty()) {
            return CompletableFuture.completedFuture(0);
        }
        if (container_values == null || container_values.isEmpty()) {
            return CompletableFuture.completedFuture(0);
        }
        if (container_keys.size() != container_values.size()) {
            throw new IllegalArgumentException("container_keys and container_values must be the same size");
        }
        int size = Math.min(container_keys.size(), container_values.size());

        Key protoKey = buildKey(key, hint, clientId, getDefaultCompressionThreshold());
        AddToRequest.Builder builder = AddToRequest.newBuilder().setKey(protoKey);

        for (int i = 0; i < size; i++) {
            OrderedPayload payload = container_keys.get(i);
            Variant upayload = container_values.get(i);
            long order = payload.getOrder() != null
                         ? payload.getOrder()
                         : 0L;
            OrderedKey orderedValue = CompressionUtils.compressKeyIfNeeded(payload.getValue(),
                                                                           payload.getOrder(),
                                                                           clientId,
                                                                           getDefaultCompressionThreshold()).build();

            Value.Builder unorderedValueBuilder = buildValueFromVariantCompressed(upayload,
                                                                                                getDefaultCompressionThreshold());
            builder.addKeyOrdered(orderedValue).addValueUnordered(unorderedValueBuilder);
        }
        builder.setType(ContainerType.ORDERED_MAP);
        CompletableFuture<Integer> future = new CompletableFuture<>();
        getStub(timeout).addElement(builder.build(), new CompletableFutureObserver<>(future, IntResponse::getSize));
        return future;
    }

    // =========================================================================
    // LIFECYCLE & OVERRIDES
    // =========================================================================

    @Override
    public void shutdown() {
        if (!ownedChannel) {
            return;
        }
        channel.shutdown();
        try {
            if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                channel.shutdownNow();
                // Allow a bit more time for a forced flush
                if (!channel.awaitTermination(2, TimeUnit.SECONDS)) {
                    System.err.println("Channel did not terminate gracefully");
                }
            }
        } catch (InterruptedException e) {
            channel.shutdownNow();
            Thread.currentThread().interrupt();
        }

        // 2. Always shut down the custom gRPC task executor
        if (customExecutor != null && !customExecutor.isShutdown()) {
            customExecutor.shutdown();
            try {
                if (!customExecutor.awaitTermination(3, TimeUnit.SECONDS)) {
                    customExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                customExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        // 3. Shut down the native Netty Epoll/Nio group (if it was created separately)
        if (eventLoopGroup != null && !eventLoopGroup.isShuttingDown()) {
            eventLoopGroup.shutdownGracefully(2, 5, TimeUnit.SECONDS);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        FastCacheAsyncSimpleClient that = (FastCacheAsyncSimpleClient) o;
        return Objects.equals(target, that.target);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(target);
    }
}