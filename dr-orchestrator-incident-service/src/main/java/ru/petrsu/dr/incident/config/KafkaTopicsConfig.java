package ru.petrsu.dr.incident.config;

public final class KafkaTopicsConfig {
    public static final String TOPIC_INCIDENTS = "dr.incidents";
    public static final String TOPIC_INCIDENTS_DLQ = "dr.incidents.dlq";
    public static final String TOPIC_SCRIPT_RUNS = "dr.script-runs";

    private KafkaTopicsConfig() {}
}
