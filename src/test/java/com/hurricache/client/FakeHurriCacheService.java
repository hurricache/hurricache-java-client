package com.hurricache.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import com.hurricache.grpc.AddToRequest;
import com.hurricache.grpc.AddToValRequest;
import com.hurricache.grpc.AtomicCas;
import com.hurricache.grpc.AtomicCasRes;
import com.hurricache.grpc.BatchValueResponse;
import com.hurricache.grpc.BinaryPayload;
import com.hurricache.grpc.BoolResponse;
import com.hurricache.grpc.ContainerGetRequest;
import com.hurricache.grpc.CreateContainerRequest;
import com.hurricache.grpc.CreateRequest;
import com.hurricache.grpc.GetRequest;
import com.hurricache.grpc.HurriCacheGrpcServiceGrpc;
import com.hurricache.grpc.IntResponse;
import com.hurricache.grpc.Key;
import com.hurricache.grpc.KeyBinaryPayload;
import com.hurricache.grpc.KeyHint;
import com.hurricache.grpc.KeyHintResponse;
import com.hurricache.grpc.KeyPositionRequest;
import com.hurricache.grpc.LockRequest;
import com.hurricache.grpc.LockResponse;
import com.hurricache.grpc.LockStatus;
import com.hurricache.grpc.ExchangeRequest;
import com.hurricache.grpc.MoveResponse;
import com.hurricache.grpc.OrderedKey;
import com.hurricache.grpc.OrderedValue;
import com.hurricache.grpc.RemoveFromContainerRequest;
import com.hurricache.grpc.TtlRequest;
import com.hurricache.grpc.TtlResponse;
import com.hurricache.grpc.UnLockRequest;
import com.hurricache.grpc.UnlockResponse;
import com.hurricache.grpc.UpdateContainerRequest;
import com.hurricache.grpc.UpdateRequest;
import com.hurricache.grpc.UpdateValueResponse;
import com.hurricache.grpc.Value;
import com.hurricache.grpc.ValueResponse;
import com.hurricache.grpc.ValueType;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Fake HurriCache gRPC service for unit tests: records the last request per
 * RPC and replies with canned responses. {@link #failAll} makes every RPC
 * fail with INTERNAL; {@link #failUnavailable} fails with UNAVAILABLE
 * (triggers smart-client backup retry).
 */
class FakeHurriCacheService extends HurriCacheGrpcServiceGrpc.HurriCacheGrpcServiceImplBase {

    final Map<String, Message> requests = new ConcurrentHashMap<>();
    volatile boolean failAll = false;
    volatile boolean failUnavailable = false;
    /** When set, every unary RPC fails with FAILED_PRECONDITION carrying this route data. */
    volatile String rerouteTo = null;

    @SuppressWarnings("unchecked")
    <T extends Message> T request(String rpc) {
        return (T) requests.get(rpc);
    }

    static Value intVal(long v) {
        return Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setIntPayload(v))
                .setValueType(ValueType.INT)
                .build();
    }

    static Value bytesVal(byte[] v) {
        return Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setPayload(ByteString.copyFrom(v)).setSize(v.length))
                .setValueType(ValueType.BYTES)
                .build();
    }

    static ValueResponse intResp(long v) {
        return ValueResponse.newBuilder().setValueUnordered(intVal(v)).build();
    }

    static Key protoKey(byte[] bytes) {
        return Key.newBuilder()
                .setPayload(KeyBinaryPayload.newBuilder()
                        .setPayload(ByteString.copyFrom(bytes)).setSize(bytes.length))
                .build();
    }

    @Override
    public void createKeyValue(CreateRequest request, StreamObserver<KeyHintResponse> obs) {
        requests.put("createKeyValue", request);
        respond(obs, KeyHintResponse.newBuilder()
                .setKeyHint(KeyHint.newBuilder().setStrongHash(11).setWeakHash(22))
                .build());
    }

    @Override
    public void getValue(GetRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("getValue", request);
        respond(obs, intResp(55));
    }

    @Override
    public void getAndDeleteValue(GetRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("getAndDeleteValue", request);
        respond(obs, intResp(77));
    }

    @Override
    public void existKey(GetRequest request, StreamObserver<BoolResponse> obs) {
        requests.put("existKey", request);
        respond(obs, BoolResponse.newBuilder().setValue(true).build());
    }

    @Override
    public void updateValue(UpdateRequest request, StreamObserver<UpdateValueResponse> obs) {
        requests.put("updateValue", request);
        respond(obs, UpdateValueResponse.newBuilder().setResult(true).setValue(intVal(42)).build());
    }

    @Override
    public void remove(GetRequest request, StreamObserver<BoolResponse> obs) {
        requests.put("remove", request);
        respond(obs, BoolResponse.newBuilder().setValue(true).build());
    }

    @Override
    public void moveData(ExchangeRequest request, StreamObserver<MoveResponse> obs) {
        requests.put("moveData", request);
        respond(obs, MoveResponse.newBuilder().setResult(com.hurricache.grpc.ExchangeResult.MOVE_OK)
                .setValue(intResp(42))
                .setDestinationKeyHint(KeyHint.newBuilder().setWeakHash(11).setStrongHash(22)).build());
    }

    @Override
    public void swapData(ExchangeRequest request, StreamObserver<MoveResponse> obs) {
        requests.put("swapData", request);
        respond(obs, MoveResponse.newBuilder().setResult(com.hurricache.grpc.ExchangeResult.SWAP_OK).build());
    }

    @Override
    public void setTtl(TtlRequest request, StreamObserver<BoolResponse> obs) {
        requests.put("setTtl", request);
        respond(obs, BoolResponse.newBuilder().setValue(true).build());
    }

    @Override
    public void getTtl(GetRequest request, StreamObserver<TtlResponse> obs) {
        requests.put("getTtl", request);
        // absolute expiry timestamp: the client converts it back to remaining ms
        respond(obs, TtlResponse.newBuilder().setTtl(System.currentTimeMillis() + 4321).build());
    }

    @Override
    public void lockObject(LockRequest request, StreamObserver<LockResponse> obs) {
        requests.put("lockObject", request);
        respond(obs, LockResponse.newBuilder().setResult(LockStatus.OK).build());
    }

    @Override
    public void unlockObject(UnLockRequest request, StreamObserver<UnlockResponse> obs) {
        requests.put("unlockObject", request);
        respond(obs, UnlockResponse.newBuilder().setResult(LockStatus.OK).build());
    }

    @Override
    public void atomicExchange(CreateRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("atomicExchange", request);
        respond(obs, intResp(1));
    }

    @Override
    public void atomicAdd(CreateRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("atomicAdd", request);
        respond(obs, intResp(105));
    }

    @Override
    public void atomicSub(CreateRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("atomicSub", request);
        respond(obs, intResp(95));
    }

    @Override
    public void atomicOr(CreateRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("atomicOr", request);
        respond(obs, intResp(7));
    }

    @Override
    public void atomicAnd(CreateRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("atomicAnd", request);
        respond(obs, intResp(6));
    }

    @Override
    public void atomicXor(CreateRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("atomicXor", request);
        respond(obs, intResp(5));
    }

    @Override
    public void atomicCompareAndSet(AtomicCas request, StreamObserver<AtomicCasRes> obs) {
        requests.put("atomicCompareAndSet", request);
        respond(obs, AtomicCasRes.newBuilder().setResult(true).build());
    }

    @Override
    public void createContainer(CreateContainerRequest request, StreamObserver<KeyHintResponse> obs) {
        requests.put("createContainer", request);
        respond(obs, KeyHintResponse.newBuilder()
                .setKeyHint(KeyHint.newBuilder().setStrongHash(33).setWeakHash(44))
                .build());
    }

    @Override
    public void getSize(GetRequest request, StreamObserver<IntResponse> obs) {
        requests.put("getSize", request);
        respond(obs, IntResponse.newBuilder().setSize(3).build());
    }

    @Override
    public void getContainer(GetRequest request, StreamObserver<BatchValueResponse> obs) {
        requests.put("getContainer", request);
        if (failAll || failUnavailable) {
            obs.onError(errorStatus());
            return;
        }
        obs.onNext(BatchValueResponse.newBuilder()
                .addKeyUnordered(protoKey(new byte[]{101}))
                .addKeyOrdered(OrderedKey.newBuilder().setOrder(3L)
                        .setPayload(KeyBinaryPayload.newBuilder()
                                .setPayload(ByteString.copyFrom(new byte[]{102})).setSize(1)))
                .addValueUnordered(intVal(10))
                .addValueOrdered(OrderedValue.newBuilder().setOrder(5L)
                        .setValueType(ValueType.INT)
                        .setValue(BinaryPayload.newBuilder().setIntPayload(7)))
                .build());
        obs.onCompleted();
    }

    @Override
    public void getElementsInRange(KeyPositionRequest request, StreamObserver<BatchValueResponse> obs) {
        requests.put("getElementsInRange", request);
        obs.onNext(BatchValueResponse.newBuilder()
                .addValueUnordered(bytesVal(new byte[]{1}))
                .addValueUnordered(bytesVal(new byte[]{2}))
                .build());
        obs.onCompleted();
    }

    @Override
    public void getAndDeleteElementsInRange(KeyPositionRequest request, StreamObserver<BatchValueResponse> obs) {
        requests.put("getAndDeleteElementsInRange", request);
        obs.onNext(BatchValueResponse.newBuilder().addValueUnordered(intVal(9)).build());
        obs.onCompleted();
    }

    @Override
    public void getHead(GetRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("getHead", request);
        respond(obs, intResp(21));
    }

    @Override
    public void getTail(GetRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("getTail", request);
        respond(obs, intResp(22));
    }

    @Override
    public void getAndDeleteHead(GetRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("getAndDeleteHead", request);
        respond(obs, intResp(23));
    }

    @Override
    public void getAndDeleteTail(GetRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("getAndDeleteTail", request);
        respond(obs, intResp(24));
    }

    @Override
    public void getElementAtPosition(KeyPositionRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("getElementAtPosition", request);
        respond(obs, intResp(25));
    }

    @Override
    public void getAndDeleteElementAtPosition(KeyPositionRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("getAndDeleteElementAtPosition", request);
        respond(obs, intResp(26));
    }

    @Override
    public void getValueInContainerByKey(ContainerGetRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("getValueInContainerByKey", request);
        respond(obs, intResp(27));
    }

    @Override
    public void existInContainerByKey(ContainerGetRequest request, StreamObserver<BoolResponse> obs) {
        requests.put("existInContainerByKey", request);
        respond(obs, BoolResponse.newBuilder().setValue(true).build());
    }

    @Override
    public void getAndDeleteValueInContainer(ContainerGetRequest request, StreamObserver<ValueResponse> obs) {
        requests.put("getAndDeleteValueInContainer", request);
        respond(obs, intResp(28));
    }

    @Override
    public void updateValueInContainer(UpdateContainerRequest request, StreamObserver<UpdateValueResponse> obs) {
        requests.put("updateValueInContainer", request);
        respond(obs, UpdateValueResponse.newBuilder().setResult(true).setValue(intVal(43)).build());
    }

    @Override
    public void deleteHead(GetRequest request, StreamObserver<IntResponse> obs) {
        requests.put("deleteHead", request);
        respond(obs, IntResponse.newBuilder().setSize(1).build());
    }

    @Override
    public void deleteTail(GetRequest request, StreamObserver<IntResponse> obs) {
        requests.put("deleteTail", request);
        respond(obs, IntResponse.newBuilder().setSize(2).build());
    }

    @Override
    public void deleteElementAtPosition(KeyPositionRequest request, StreamObserver<IntResponse> obs) {
        requests.put("deleteElementAtPosition", request);
        respond(obs, IntResponse.newBuilder().setSize(4).build());
    }

    @Override
    public void deleteFromContainerByKey(ContainerGetRequest request, StreamObserver<IntResponse> obs) {
        requests.put("deleteFromContainerByKey", request);
        respond(obs, IntResponse.newBuilder().setSize(1).build());
    }

    @Override
    public void deleteFromContainerByKeyValue(RemoveFromContainerRequest request, StreamObserver<IntResponse> obs) {
        requests.put("deleteFromContainerByKeyValue", request);
        respond(obs, IntResponse.newBuilder().setSize(2).build());
    }

    @Override
    public void addElement(AddToRequest request, StreamObserver<IntResponse> obs) {
        requests.put("addElement", request);
        respond(obs, IntResponse.newBuilder().setSize(5).build());
    }

    @Override
    public void addElementToTail(AddToRequest request, StreamObserver<IntResponse> obs) {
        requests.put("addElementToTail", request);
        respond(obs, IntResponse.newBuilder().setSize(6).build());
    }

    @Override
    public void addElementToHead(AddToRequest request, StreamObserver<IntResponse> obs) {
        requests.put("addElementToHead", request);
        respond(obs, IntResponse.newBuilder().setSize(7).build());
    }

    @Override
    public void addElementToPositionByValue(AddToValRequest request, StreamObserver<IntResponse> obs) {
        requests.put("addElementToPositionByValue", request);
        respond(obs, IntResponse.newBuilder().setSize(8).build());
    }

    private <R> void respond(StreamObserver<R> obs, R response) {
        if (rerouteTo != null) {
            obs.onError(Status.FAILED_PRECONDITION.withDescription(rerouteTo).asRuntimeException());
            return;
        }
        if (failAll || failUnavailable) {
            obs.onError(errorStatus());
            return;
        }
        obs.onNext(response);
        obs.onCompleted();
    }

    private StatusRuntimeException errorStatus() {
        return failUnavailable ? Status.UNAVAILABLE.asRuntimeException() : Status.INTERNAL.asRuntimeException();
    }
}
