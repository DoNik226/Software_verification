package ru.petrsu.dr.incident.exception;

public final class IncidentExceptions {
    private IncidentExceptions() {}

    public static class InvalidIncidentJsonException extends RuntimeException {
        public InvalidIncidentJsonException(String message, Throwable cause) { super(message, cause); }
    }

    public static class IncidentNotFoundException extends RuntimeException {
        public IncidentNotFoundException(String message) { super(message); }
    }
}
