package com.dynamo.replication;

import java.util.Map;

public final class QuorumFailureException extends IllegalStateException {
    private final int required;
    private final int acknowledged;
    private final Map<String, Throwable> failures;

    public QuorumFailureException(int required, int acknowledged, Map<String, Throwable> failures) {
        this(required, acknowledged, failures, null);
    }

    public QuorumFailureException(int required, int acknowledged,
                                  Map<String, Throwable> failures, Throwable cause) {
        this("Write", required, acknowledged, failures, cause);
    }

    static QuorumFailureException forRead(int required, int acknowledged,
                                          Map<String, Throwable> failures, Throwable cause) {
        return new QuorumFailureException("Read", required, acknowledged, failures, cause);
    }

    private QuorumFailureException(String operation, int required, int acknowledged,
                                   Map<String, Throwable> failures, Throwable cause) {
        super(operation + " quorum failed: required " + required
                + ", acknowledged " + acknowledged
                + ", failed nodes " + failures.keySet(), cause);
        this.required = required;
        this.acknowledged = acknowledged;
        this.failures = Map.copyOf(failures);
    }

    public int required() {
        return required;
    }

    public int acknowledged() {
        return acknowledged;
    }

    public Map<String, Throwable> failures() {
        return failures;
    }
}
