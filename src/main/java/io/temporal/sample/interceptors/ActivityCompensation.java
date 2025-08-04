package io.temporal.sample.interceptors;

import io.temporal.workflow.Functions;

public class ActivityCompensation {
  public static AutoCloseable newCompensation(Functions.Proc1<Exception> compensation) {
    PauseResumeWorkflowOutboundCallsInterceptor.setCompensation(compensation);
    return PauseResumeWorkflowOutboundCallsInterceptor::cleanCompensation;
  }
}
