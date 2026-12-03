package it.axon.poc;

import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Emitter;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.jboss.logging.Logger;

@ApplicationScoped
public class BrokerFlow {
    private static final Logger LOG = Logger.getLogger(BrokerFlow.class);
    private final Set<String> applied = ConcurrentHashMap.newKeySet();
    private final Set<String> failedOnce = ConcurrentHashMap.newKeySet();

    @Inject
    @Channel("poc-out")
    Emitter<String> emitter;

    public CompletionStage<Void> publish(String id) {
        return emitter.send(id);
    }

    @Incoming("poc-in")
    public CompletionStage<Void> consume(Message<String> message) {
        String id = message.getPayload();

        // Solo test manuale del nack. Il comportamento di redelivery/DLQ dipende
        // dal connector e dalla configurazione del broker.
        if (id.startsWith("nack-") && failedOnce.add(id)) {
            LOG.warnf("POC_NACK id=%s", id);
            return message.nack(new IllegalStateException("nack intenzionale del PoC"));
        }

        if (applied.add(id)) {
            LOG.infof("POC_APPLIED id=%s", id);
        } else {
            LOG.infof("POC_DUPLICATE_IGNORED id=%s", id);
        }
        return message.ack();
    }
}