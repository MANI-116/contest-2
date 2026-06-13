import type { QueuedStep } from "../types/workflow"
import { podPool } from "../k8s/pod-pool"
import { resultQueue } from "../queue/result-queue"

/**
 * TODO: Implement this class.
 *
 * The pod manager receives a step, runs it inside a leased pod,
 * and publishes status events to the result queue.
 *
 * dispatch(step) must:
 *   1. Call podPool.acquirePod() to lease a free pod
 *   2. Push { status: "RUNNING", podId, stepId, workflowId } to resultQueue
 *   3. Call podPool.execInPod(podId, step.command)
 *   4. Push { status: "COMPLETED", stdout, exitCode: 0 } to resultQueue
 *   5. Call podPool.releasePod(podId)
 *
 *   On any error:
 *   4. Push { status: "FAILED", error: err.message } to resultQueue
 *   5. Call podPool.releasePod(podId)  ← always release in finally block
 *
 * IMPORTANT: Pod manager never reads or writes workflow state.
 * It only pushes to the result queue.
 */
export class PodManager {
  async dispatch(step: QueuedStep): Promise<void> {
    void step
    void podPool
    void resultQueue
    //step1 --> aquire the pod
    const pod = await podPool.acquirePod();
    try {
      //step 2 --> publish { status}
      await resultQueue.push({  stepId: step.stepId,
                      workflowId: step.workflowId,
                      podId: pod.podId,
                      status: "RUNNING" 
      })

        //step 3:
  
      await podPool.execInPod(pod.podId,step.command);  
      
      //every command completed
            //step-4:pusblish completed
      await resultQueue.push({
        stepId:step.stepId,
        workflowId:step.workflowId,
        podId:pod.podId,
        status:"COMPLETED"
      })
      
    } catch (error:any) {

        await resultQueue.push({
          stepId:step.stepId,
        workflowId:step.workflowId,
        podId:pod.podId,
        status:"FAILED"

        })
      
    }finally{
    //step5:release pod
     await podPool.releasePod(pod.podId);
    }
   
  }
}

export const podManager = new PodManager()
