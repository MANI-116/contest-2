import type { StepResult, StepStatus, Workflow } from "../types/workflow"
import { getWorkflow, setWorkflow } from "./workflow-store"
import { getReadySteps } from "./dag"
import { stepQueue } from "../queue/step-queue"
import { resultQueue } from "../queue/result-queue"
import { podManager } from "../pod-manager/pod-manager"
import { type WorkflowState,StepState } from "../types/workflow"
/**
 * TODO: Implement this class.
 *
 * The orchestrator is the brain of the system. It ties together
 * the DAG resolver, step queue, result queue, and pod manager.
 *
 * submitWorkflow(workflow):
 *   1. Store workflow in workflow-store with all steps as PENDING
 *   2. Run getReadySteps() to find immediately runnable steps
 *   3. Push each ready step into the step queue
 *   4. Mark those steps as QUEUED in workflow-store
 *
 * IMPORTANT: Store the workflow state before enqueueing the first ready step.
 * Result events can come back quickly, and the result handler must be able
 * to find the workflow in workflow-store.
 *
 * start():
 *   - Begin consuming from the result queue
 *   - Begin draining the step queue (send steps to pod manager)
 *   - For Section 1: sequential is fine
 *   - For Section 2: run parallel dispatch
 *
 * On StepResult received (from result queue consumer):
 *   1. Update the step's status in workflow-store
 *   2. If COMPLETED: run getReadySteps() again, enqueue newly unblocked steps
 *   3. Check if all steps done → update workflow status to "completed" or "failed"
 *
 * INVARIANT: Backend is the ONLY place that writes stepStatus.
 * Pod manager only pushes events. Orchestrator reads events and updates state.
 */
export class Orchestrator {
  async submitWorkflow(workflow: Workflow): Promise<void> {
 
    let statusRecord:Record<string,StepState>={};
    const workflowState:WorkflowState = {
                        workflowId: workflow.workflowId,
                        status: "pending",
                        steps: workflow.steps,
                        stepState: statusRecord
                        }
    const stepstatus:Record<string,StepStatus> = {}
    for(const step of workflow.steps){
      const stepState:StepState = {
          stepId: step.id,
          status: "PENDING",
          podId: null
      }
      statusRecord[step.id]=stepState;
      stepstatus[step.id]="PENDING";

    }

  setWorkflow(workflow.workflowId,workflowState)

  const readStates = getReadySteps(workflowState.steps,stepstatus);

    for(const readyState of readStates){
      const wf = getWorkflow(workflow.workflowId);
      if(!wf) throw new Error("work flow not identified");
      workflowState.stepState[readyState.id].status = "QUEUED";
      setWorkflow(wf.workflowId,workflowState);

      const res = await stepQueue.enqueue({
            stepId: readyState.id,
            workflowId: workflow.workflowId,
            command: readyState.command,
            enqueuedAt: Date.now()
          });

    }

  
    
  }

  async start(): Promise<void> {
    void resultQueue
    void podManager

    async function handler(result: StepResult){
       
         const wf = getWorkflow(result.workflowId);
        if(!wf) throw new Error("wf not found");

        wf.stepState[result.stepId] = {  stepId: result.stepId,
                    status: result.status,
                    podId: result.podId,
                    stdout: result.stdout,
                    exitCode: result.exitCode,
                    error: result.error,
                  };
        //update the wf
        setWorkflow(result.workflowId,wf);
        if(result.status === "COMPLETED"){
          let stateStatus:Record<string,StepStatus>={};
          for(const step of Object.values(wf.stepState)){
            stateStatus[step.stepId]=step.status;

          }
           const readyStates = getReadySteps(wf.steps,stateStatus);
           //update the states of the ready states
          for(const readyState of readyStates){
        
            wf.stepState[readyState.id].status = "QUEUED";
            setWorkflow(wf.workflowId,wf);

            const res = await stepQueue.enqueue({
                  stepId: readyState.id,
                  workflowId: wf.workflowId,
                  command: readyState.command,
                  enqueuedAt: Date.now()
                });

          }

          if(readyStates.length===0){
            //all the steps are completed or failed:
            let completed = true;
            for(const state of Object.values(wf.stepState)){
              if(state.status != "COMPLETED"){
                completed=false;

              }
            }

            if(completed){
              wf.status="completed";
            }
          }

        }          

    }
    while(true){
      resultQueue.consume(handler);



      const step = await stepQueue.dequeue();
      while(step){
        await podManager.dispatch(step)
      }
    
    }



    
   
    throw new Error("TODO: implement start")
  }
}

export const orchestrator = new Orchestrator()
