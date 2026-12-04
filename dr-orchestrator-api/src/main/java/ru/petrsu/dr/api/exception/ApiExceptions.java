package ru.petrsu.dr.api.exception;

public final class ApiExceptions {
    private ApiExceptions() {}

    public static class SystemNotFoundException extends RuntimeException {
        public SystemNotFoundException(String message) { super(message); }
    }

    public static class DuplicateSystemCodeException extends RuntimeException {
        public DuplicateSystemCodeException(String message) { super(message); }
    }

    public static class SystemHasActiveIncidentsException extends RuntimeException {
        public SystemHasActiveIncidentsException(String message) { super(message); }
    }

    public static class ScriptStructureNotFoundException extends RuntimeException {
        public ScriptStructureNotFoundException(String message) { super(message); }
    }
}
