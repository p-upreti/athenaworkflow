package example.workflow;

import static example.workflow.Workflow.*;

import java.net.URI;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@Profile("api")
@RestController
@RequestMapping("/workflows")
class WorkflowApi {
    record Accepted(UUID id) {}
    record StepView(Status status, List<Attempt> attempts) {}
    record RunView(UUID id, UUID retryOf, Instant createdAt, Status status,
                   Definition definition, Map<String, StepView> steps) {}

    private final WorkflowStore store;

    WorkflowApi(WorkflowStore store) {
        this.store = store;
    }

    @PostMapping
    ResponseEntity<Accepted> submit(@RequestBody Definition definition) {
        return created(store.submit(Workflow.validate(definition)));
    }

    @GetMapping
    List<WorkflowStore.Summary> list(@RequestParam(defaultValue = "50") int limit,
                                    @RequestParam(defaultValue = "0") long offset) {
        if (limit < 1 || limit > 100 || offset < 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid limit or offset");
        }
        return store.list(limit, offset);
    }

    @GetMapping("/{id}")
    RunView get(@PathVariable UUID id) {
        WorkflowStore.Run run = store.get(id);
        Map<String, StepView> steps = new LinkedHashMap<>();
        run.state().steps().forEach((key, value) -> steps.put(key, view(value)));
        return new RunView(run.id(), run.retryOf(), run.createdAt(), run.status(),
                run.state().definition(), steps);
    }

    @GetMapping("/{id}/steps/{stepId}")
    StepView step(@PathVariable UUID id, @PathVariable String stepId) {
        Step step = store.get(id).state().steps().get(stepId);
        if (step == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Step not found");
        }
        return view(step);
    }

    @PostMapping("/{id}/retry")
    ResponseEntity<Accepted> retry(@PathVariable UUID id) {
        return created(store.retry(id));
    }

    private static StepView view(Step step) {
        return new StepView(step.status, List.copyOf(step.attempts));
    }

    private static ResponseEntity<Accepted> created(UUID id) {
        return ResponseEntity.created(URI.create("/workflows/" + id)).body(new Accepted(id));
    }
}
