package com.hurricache.client.intf;

public final class MoveResult {
    private final com.hurricache.grpc.MoveResult status;
    private final Variant value;
    private final OrderedVariant orderedValue;
    private final String message;
    private final KeyHintData hint;

    public MoveResult(com.hurricache.grpc.MoveResult status, Variant value,
                      OrderedVariant orderedValue, String message, KeyHintData hint) {
        this.status = status;
        this.value = value;
        this.orderedValue = orderedValue;
        this.message = message;
        this.hint = hint;
    }

    public com.hurricache.grpc.MoveResult getStatus() {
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
        return status == com.hurricache.grpc.MoveResult.MOVE_OK;
    }
}
