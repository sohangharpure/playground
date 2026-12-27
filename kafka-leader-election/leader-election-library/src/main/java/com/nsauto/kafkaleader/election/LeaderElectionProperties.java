package com.nsauto.kafkaleader.election;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * @param adapter    logical adapter name, the same on every node; each name is a separate election
 * @param topic      single-partition topic used only for assignment
 * @param instanceId name of this node, for logs and the status endpoint
 * @param siteActive false keeps this site out of the election altogether
 */
@ConfigurationProperties("leader-election")
public record LeaderElectionProperties(
        String adapter,
        @DefaultValue("adapters.leader") String topic,
        @DefaultValue("local") String instanceId,
        @DefaultValue("true") boolean siteActive,
        @DefaultValue("10s") Duration sessionTimeout,
        @DefaultValue("3s") Duration heartbeatInterval) {
}
