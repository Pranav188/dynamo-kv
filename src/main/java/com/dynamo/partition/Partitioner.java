package com.dynamo.partition;

import java.util.List;

public interface Partitioner {
    void addNode(String nodeId);
    void removeNode(String nodeId);
    List<String> getPreferenceList(String key, int n);
}
