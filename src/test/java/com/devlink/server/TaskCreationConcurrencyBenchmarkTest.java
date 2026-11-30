package com.devlink.server;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import com.devlink.server.common.BusinessException;
import com.devlink.server.domain.agent.Agent;
import com.devlink.server.domain.agent.ToolType;
import com.devlink.server.domain.team.Team;
import com.devlink.server.domain.user.User;
import com.devlink.server.dto.CreateTaskRequest;
import com.devlink.server.dto.TaskRoutingResult;
import com.devlink.server.repository.AgentRepository;
import com.devlink.server.repository.TaskRepository;
import com.devlink.server.repository.TeamRepository;
import com.devlink.server.repository.UserRepository;
import com.devlink.server.service.TaskCreationService;
import com.devlink.server.service.TaskRoutingService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.when;

/**
 * 같은 requestKey의 작업 생성 요청을 동시에 보냈을 때의 결과를 반복해서 센다.
 * 한 묶음(round)은 같은 요청 N건을 CyclicBarrier로 동시에 출발시킨 것이다. 경합을 강제로 만들지 않고 자연 경합을 잰다.
 * <p>
 * 2026-11-30에 dab361c(작업 동시 생성 시 기존 작업 재조회로 복구) 직전과 직후 커밋에서 같은 방식으로 잰 값:
 * <ul>
 * <li>2건 × 300묶음(600건): 수정 전 실패 300건(묶음마다 1건) → 수정 후 0건</li>
 * <li>8건 × 100묶음(800건): 수정 전 실패 700건(묶음마다 7건) → 수정 후 0건</li>
 * </ul>
 * 수정 전 실패는 서비스에서 DataIntegrityViolationException이었고, 당시 전역 예외 처리기는 이를
 * 409 REQUEST_KEY_CONFLICT로 응답했다. 저장된 작업은 수정 전에도 묶음당 1건이었다(유니크 제약).
 * 결과 한 줄은 표준 출력에 "TASK_CREATE_CONCURRENCY"로 남는다.
 */
class TaskCreationConcurrencyBenchmarkTest extends AbstractIntegrationTest {
    @Autowired TaskCreationService service;
    @MockitoBean TaskRoutingService routing;
    @Autowired TaskRepository tasks;
    @Autowired UserRepository users;
    @Autowired TeamRepository teams;
    @Autowired AgentRepository agents;

    @BeforeEach
    void setup() {
        when(routing.sendTask(anyLong())).thenAnswer(invocation ->
                new TaskRoutingResult(invocation.getArgument(0), TaskRoutingResult.Status.SENT, "event", "connection"));
        when(routing.isAwaitingAck(any())).thenReturn(true);
    }

    @Test
    void twoSimultaneousDuplicatesAllSucceedAsOneTask() throws Exception {
        assertNoFailures(run(2, 300));
    }

    @Test
    void eightSimultaneousDuplicatesAllSucceedAsOneTask() throws Exception {
        assertNoFailures(run(8, 100));
    }

    private void assertNoFailures(Result result) {
        System.out.println("TASK_CREATE_CONCURRENCY " + result);
        assertThat(result.outcomes()).containsOnlyKeys("OK");
        assertThat(result.failed()).isZero();
        // 한 묶음의 요청은 모두 같은 작업 ID를 받고, 저장과 전달은 묶음당 한 번이다.
        assertThat(result.roundsWithDifferentIds()).isZero();
        assertThat(result.storedTasks()).isEqualTo(result.rounds());
        assertThat(result.sendTaskCalls()).isEqualTo(result.rounds());
    }

    private Result run(int threads, int rounds) throws Exception {
        String seed = UUID.randomUUID().toString();
        Long userId = users.save(User.create(seed + "@test.com", "Tester", null, "hash")).getId();
        Long teamId = teams.save(Team.create("Test", seed)).getId();
        Long agentId = agents.save(Agent.create(teamId, userId, "Agent", null, ToolType.CODEX, "project")).getId();
        long sendsBefore = sendTaskCalls();
        Map<String, Integer> outcomes = new TreeMap<>();
        int requests = 0;
        int failed = 0;
        int roundsWithDifferentIds = 0;
        try (var executor = Executors.newFixedThreadPool(threads)) {
            for (int round = 0; round < rounds; round++) {
                var request = new CreateTaskRequest(seed.substring(0, 20) + "-" + round, agentId, "Implement feature");
                var barrier = new CyclicBarrier(threads);
                List<Future<Long>> futures = new ArrayList<>();
                for (int i = 0; i < threads; i++) {
                    Callable<Long> call = () -> {
                        barrier.await();
                        return service.create(teamId, agentId, request).taskId();
                    };
                    futures.add(executor.submit(call));
                }
                Set<Long> ids = new HashSet<>();
                for (Future<Long> future : futures) {
                    requests++;
                    try {
                        ids.add(future.get());
                        outcomes.merge("OK", 1, Integer::sum);
                    } catch (ExecutionException exception) {
                        failed++;
                        Throwable cause = exception.getCause();
                        String name = cause instanceof BusinessException business
                                ? "BusinessException:" + business.getErrorCode()
                                : cause.getClass().getSimpleName();
                        outcomes.merge(name, 1, Integer::sum);
                    }
                }
                if (ids.size() > 1) {
                    roundsWithDifferentIds++;
                }
            }
        }
        long stored = tasks.findByTeamIdOrderByCreatedAtDesc(teamId).size();
        return new Result(threads, rounds, requests, failed, roundsWithDifferentIds, stored,
                sendTaskCalls() - sendsBefore, outcomes);
    }

    private long sendTaskCalls() {
        return mockingDetails(routing).getInvocations().stream()
                .filter(invocation -> invocation.getMethod().getName().equals("sendTask"))
                .count();
    }

    private record Result(int threads, int rounds, int requests, int failed, int roundsWithDifferentIds,
            long storedTasks, long sendTaskCalls, Map<String, Integer> outcomes) {
    }
}
