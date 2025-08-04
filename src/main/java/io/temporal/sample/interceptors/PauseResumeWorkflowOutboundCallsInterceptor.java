package io.temporal.sample.interceptors;

import com.google.common.base.Throwables;
import io.temporal.common.SearchAttributeKey;
import io.temporal.common.interceptors.WorkflowOutboundCallsInterceptor;
import io.temporal.common.interceptors.WorkflowOutboundCallsInterceptorBase;
import io.temporal.workflow.CompletablePromise;
import io.temporal.workflow.Functions;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowThreadLocal;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

public class PauseResumeWorkflowOutboundCallsInterceptor extends WorkflowOutboundCallsInterceptorBase {

    private final SearchAttributeKey<Boolean> PAUSE_SA =
            SearchAttributeKey.forBoolean("pause");
    private static final WorkflowThreadLocal<String> callbackLocal =
            WorkflowThreadLocal.withCachedInitial(() -> null);

    private enum Action {
        RETRY,
        FAIL
    }

    private class ActivityRetryState<R> {
        private final ActivityInput<R> input;
        private final CompletablePromise<R> asyncResult = Workflow.newPromise();
        private CompletablePromise<Action> action;
        private Exception lastFailure;
        private int attempt;
        private final Functions.Proc1<Exception> compensation;

        private ActivityRetryState(ActivityInput<R> input, Functions.Proc1<Exception> compensation) {
            this.input = input;
            this.compensation = compensation;
        }

        ActivityOutput<R> execute() {
            return executeWithAsyncRetry();
        }

        // Executes activity with retry based on signaled action asynchronously
        private ActivityOutput<R> executeWithAsyncRetry() {
            attempt++;
            lastFailure = null;
            action = null;
            ActivityOutput<R> result =
                    PauseResumeWorkflowOutboundCallsInterceptor.super.executeActivity(input);

            result
                    .getResult()
                    .handle(
                            (r, failure) -> {
                                // No failure complete
                                if (failure == null) {
                                    Workflow.upsertTypedSearchAttributes(
                                            PAUSE_SA.valueUnset(), PAUSE_SA.valueSet(false));
                                    pendingActivities.remove(this);
                                    asyncResult.complete(r);
                                    return null;
                                }
                                // Asynchronously executes requested action when signal is received.
                                Workflow.upsertTypedSearchAttributes(
                                        PAUSE_SA.valueUnset(), PAUSE_SA.valueSet(true));
                                if (compensation != null) {
                                  // If there is a compensation function, call it with the failure.
                                  try {
                                    System.out.println("Applying Compensation ####");
                                    compensation.apply(failure);
                                  } catch (RuntimeException e) {
                                    asyncResult.completeExceptionally(e);
                                    return null;
                                  }
                                } else {
                                  System.out.println("Compensation IS NULL ####");
                                }
                                lastFailure = failure;
                                action = Workflow.newPromise();
                                return action.thenApply(
                                        a -> {
                                            if (a == Action.FAIL) {
                                                Workflow.upsertTypedSearchAttributes(
                                                        PAUSE_SA.valueUnset(), PAUSE_SA.valueSet(false));
                                                asyncResult.completeExceptionally(failure);
                                            } else {
                                                // Retries recursively.
                                                executeWithAsyncRetry();
                                            }
                                            return null;
                                        });
                            });
            return new ActivityOutput<>(result.getActivityId(), asyncResult);
        }

        public void retry() {
            if (action == null) {
                return;
            }
            action.complete(Action.RETRY);
        }

        public void fail() {
            if (action == null) {
                return;
            }
            action.complete(Action.FAIL);
        }

        public String getStatus() {
            String activityName = input.getActivityName();
            if (lastFailure == null) {
                return "Executing activity \"" + activityName + "\". Attempt=" + attempt;
            }
            if (!action.isCompleted()) {
                return "Last \""
                        + activityName
                        + "\" activity failure:\n"
                        + Throwables.getStackTraceAsString(lastFailure)
                        + "\n\nretry or fail ?";
            }
            return (action.get() == Action.RETRY ? "Going to retry" : "Going to fail")
                    + " activity \""
                    + activityName
                    + "\"";
        }
    }

    private final List<ActivityRetryState<?>> pendingActivities = new ArrayList<>();

    private static final WorkflowThreadLocal<Functions.Proc1<Exception>> compensation =
          new WorkflowThreadLocal<>();

    public PauseResumeWorkflowOutboundCallsInterceptor(WorkflowOutboundCallsInterceptor next) {
        super(next);
        Workflow.registerListener(
                new PauseResumeInterceptorListener() {
                    @Override
                    public void retry() {
                        for (ActivityRetryState<?> pending : pendingActivities) {
                            pending.retry();
                        }
                    }

                    @Override
                    public void fail() {
                        for (ActivityRetryState<?> pending : pendingActivities) {
                            pending.fail();
                        }
                    }

                    @Override
                    public String getPendingActivitiesStatus() {
                        StringBuilder result = new StringBuilder();
                        for (ActivityRetryState<?> pending : pendingActivities) {
                            if (result.length() > 0) {
                                result.append('\n');
                            }
                            result.append(pending.getStatus());
                        }
                        return result.toString();
                    }
                });
    }

    @Override
    public <R> ActivityOutput<R> executeActivity(ActivityInput<R> input) {
      var c = compensation.get();
      ActivityRetryState<R> retryState = new ActivityRetryState<R>(input, c);
      pendingActivities.add(retryState);
      return retryState.execute();
    }

    static void setCompensation(Functions.Proc1<Exception> c) {
      System.out.println("Setting compensation");
      compensation.set(c);
    }

    static void cleanCompensation() {
      System.out.println("Cleanup compensation");
      compensation.set(null);
    }
}
