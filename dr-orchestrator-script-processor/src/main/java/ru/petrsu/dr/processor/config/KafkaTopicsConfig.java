package ru.petrsu.dr.processor.config;

public final class KafkaTopicsConfig {
    public static final String TOPIC_SCRIPT_RUNS = "dr.script-runs";
    public static final String TOPIC_AGENT_COMMANDS = "dr.agent-commands";
    public static final String TOPIC_AGENT_RESPONSES = "dr.agent-responses";

    private KafkaTopicsConfig() {}
}
