package example.workflow;

import static example.workflow.Workflow.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.server.ResponseStatusException;

class WorkflowApiTest {
    private static final UUID ID = UUID.fromString("28952868-19c5-4d96-a55d-e82f19a81ca0");
    private static final Instant NOW = Instant.parse("2025-01-01T00:00:00Z");
    private static final String VALID = """
            {"name":"demo","steps":[{"id":"fetch","action":"SLEEP"}]}
            """;
    private final WorkflowStore store = mock(WorkflowStore.class);
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.standaloneSetup(new WorkflowApi(store)).build();
    }

    @Test
    void submitsValidatedDefinitionAndReturnsLocation() throws Exception {
        when(store.submit(any())).thenReturn(ID);
        mvc.perform(post("/workflows").contentType(MediaType.APPLICATION_JSON).content(VALID))
                .andExpect(status().isCreated()).andExpect(header().string("Location", "/workflows/" + ID))
                .andExpect(jsonPath("$.id").value(ID.toString()));
        verify(store).submit(argThat(definition -> definition.steps().getFirst().retry().maxRetries() == 0));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "{broken", "null", "{}",
            "{\"name\":\"demo\",\"steps\":[{\"id\":\"a\",\"action\":\"UNKNOWN\"}]}",
            "{\"name\":\"demo\",\"steps\":[{\"id\":\"a\",\"action\":\"SLEEP\",\"dependsOn\":[\"a\"]}]}"})
    void invalidBodyReturnsBadRequestBeforeWriting(String body) throws Exception {
        mvc.perform(post("/workflows").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(store);
    }

    @Test
    void listsWithDefaultAndExplicitPagination() throws Exception {
        var summary = new WorkflowStore.Summary(ID, null, NOW, Status.PENDING, "demo");
        when(store.list(50, 0)).thenReturn(List.of(summary));
        when(store.list(3, 7)).thenReturn(List.of());
        mvc.perform(get("/workflows")).andExpect(status().isOk())
                .andExpect(jsonPath("$[0].id").value(ID.toString()));
        mvc.perform(get("/workflows").param("limit", "3").param("offset", "7"))
                .andExpect(status().isOk()).andExpect(content().json("[]"));
        verify(store).list(50, 0);
        verify(store).list(3, 7);
    }

    @ParameterizedTest
    @ValueSource(strings = {"limit=0", "limit=101", "offset=-1", "offset=nope"})
    void rejectsInvalidPagination(String query) throws Exception {
        mvc.perform(get("/workflows?" + query)).andExpect(status().isBadRequest());
        verifyNoInteractions(store);
    }

    @Test
    void returnsRunAndAttemptDetailsWithoutExposingLeaseToken() throws Exception {
        State state = sampleState();
        Node node = state.definition().steps().getFirst();
        Step step = state.steps().get("fetch");
        step.start(ID, node, "worker-1", NOW);
        step.finish(node.retry(), NOW.plusSeconds(1), "action failed");
        when(store.get(ID)).thenReturn(new WorkflowStore.Run(ID, null, NOW, Status.FAILED, state));

        mvc.perform(get("/workflows/{id}", ID)).andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("FAILED"))
                .andExpect(jsonPath("$.steps.fetch.attempts[0].error").value("action failed"))
                .andExpect(jsonPath("$.steps.fetch.token").doesNotExist());
        mvc.perform(get("/workflows/{id}/steps/fetch", ID)).andExpect(status().isOk())
                .andExpect(jsonPath("$.attempts[0].number").value(1))
                .andExpect(jsonPath("$.attempts[0].workerId").value("worker-1"));
        mvc.perform(get("/workflows/{id}/steps/missing", ID)).andExpect(status().isNotFound());
    }

    @Test
    void mapsMissingRunAndMalformedIdentifier() throws Exception {
        when(store.get(ID)).thenThrow(new ResponseStatusException(HttpStatus.NOT_FOUND));
        mvc.perform(get("/workflows/{id}", ID)).andExpect(status().isNotFound());
        mvc.perform(get("/workflows/not-a-uuid")).andExpect(status().isBadRequest());
    }

    @Test
    void returnsNewRunIdOnRetryAndMapsConflictAndMissingRun() throws Exception {
        UUID newId = UUID.randomUUID();
        when(store.retry(ID)).thenReturn(newId)
                .thenThrow(new ResponseStatusException(HttpStatus.CONFLICT))
                .thenThrow(new ResponseStatusException(HttpStatus.NOT_FOUND));
        mvc.perform(post("/workflows/{id}/retry", ID)).andExpect(status().isCreated())
                .andExpect(jsonPath("$.id").value(newId.toString()));
        mvc.perform(post("/workflows/{id}/retry", ID)).andExpect(status().isConflict());
        mvc.perform(post("/workflows/{id}/retry", ID)).andExpect(status().isNotFound());
    }

    private static State sampleState() {
        return State.initial(validate(new Definition("demo",
                List.of(new Node("fetch", Action.SLEEP, null, null, null)))), NOW);
    }
}
