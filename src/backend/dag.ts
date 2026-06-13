import type { WorkflowStep, StepStatus } from "../types/workflow"

export function getReadySteps(
  steps: WorkflowStep[],
  stepStatus: Record<string, StepStatus>
): WorkflowStep[] {

  //map-stepID to status
  //map- stepId to dependency

  const statusMap = new Map<string,StepStatus>();
  const dependencyGraph = new Map<string,WorkflowStep>();
  for(const step of steps){
    dependencyGraph.set(step.id,step);
    statusMap.set(step.id,stepStatus[step.id]);
  }
  const result:WorkflowStep[]=[];
  for(const values of dependencyGraph.values()){
    //check wether the entry is independent or all dependencies are complted if yes push to the result
    if(statusMap.get(values.id) != "PENDING" ) continue;

    //no dependencies
    if(!values.dependsOn ) {
      result.push(values);
      continue;
    }

    //all dependecies are comnpleted --> if the dependency is FAILED mark the dependency as FAILED;
    let allDepenciesCompleted = true;
    for(const dependency of values.dependsOn){
      const status = statusMap.get(dependency);
      if( status ==="SKIPPED" ){
        allDepenciesCompleted= false;
         statusMap.set(values.id,"SKIPPED");
         break;
      }
       if( status ==="FAILED" ){
        allDepenciesCompleted= false;
         statusMap.set(values.id,"FAILED");
         break;
      }

      if(status === "COMPLETED"){
        continue;
  
      }else{
        allDepenciesCompleted= false;
        break;
      }
    }
    if(allDepenciesCompleted){
      result.push(values);
    }
  }

  return result;
 
}
