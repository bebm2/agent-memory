package com.agentmemory.spi;

public class OutboxException extends RuntimeException {
    public OutboxException(String message) { super(message); }
    public OutboxException(String message, Throwable cause) { super(message, cause); }
}
