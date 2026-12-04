package ru.petrsu.dr.api.config;

public final class KafkaTopicsConfig {
    public static final String TOPIC_INCIDENTS = "dr.incidents";
    public static final String TOPIC_INCIDENTS_DLQ = "dr.incidents.dlq";
    public static final String TOPIC_SCRIPT_RUNS = "dr.script-runs";
    public static final String TOPIC_AGENT_COMMANDS = "dr.agent-commands";
    public static final String TOPIC_AGENT_RESPONSES = "dr.agent-responses";

    private KafkaTopicsConfig() {}
}
