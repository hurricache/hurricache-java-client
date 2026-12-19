package com.hurricache.client.intf;

public final class MoveResult {
    private final com.hurricache.grpc.ExchangeResult status;
    private final Variant value;
    private final OrderedVariant orderedValue;
    private final String message;
    private final KeyHintData hint;

    public MoveResult(com.hurricache.grpc.ExchangeResult status, Variant value,
                      OrderedVariant orderedValue, String message, KeyHintData hint) {
        this.status = status;
        this.value = value;
        this.orderedValue = orderedValue;
        this.message = message;
        this.hint = hint;
    }

    public com.hurricache.grpc.ExchangeResult getStatus() {
        return status;
    }

    public Variant getValue() {
        return value;
    }

    public OrderedVariant getOrderedValue() {
        return orderedValue;
    }

    public String getMessage() {
        return message;
    }

    public KeyHintData getHint() {
        return hint;
    }

    public boolean isSuccess() {
        return status == com.hurricache.grpc.ExchangeResult.MOVE_OK
                || status == com.hurricache.grpc.ExchangeResult.SWAP_OK;
    }
}
