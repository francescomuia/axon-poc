package it.axon.poc;

import java.util.concurrent.CompletionStage;

import jakarta.inject.Inject;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

@Path("/poc/events")
@Produces(MediaType.TEXT_PLAIN)
public class BrokerPocResource {
    @Inject
    BrokerFlow flow;

    @POST
    @Path("/{id}")
    public CompletionStage<Response> publish(@PathParam("id") String id) {
        return flow.publish(id)
                .thenApply(ignored -> Response.accepted("queued: " + id).build());
    }
}