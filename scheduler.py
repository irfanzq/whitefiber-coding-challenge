import argparse
import json
import time
import concurrent.futures

from collections import defaultdict, deque

# Function to calculate the expected runtime of the tasks
def calculate_expected_runtime(tasks):
    tasks_name_mapping = {task["name"]: task for task in tasks}
    task_dict = {}

    def find_task_duration(task_name):
        if task_name in task_dict:
            return task_dict[task_name]
        
        
        task = tasks_name_mapping[task_name]
        if not task["dependencies"]:
            task_dict[task_name] = task["duration"]
            
        else:
            depended_task_time = [
                find_task_duration(task_dependency) for task_dependency in task["dependencies"]
                ]
            task_dict[task_name] = max(depended_task_time) + task["duration"]
            
        return task_dict[task_name]

    return max(find_task_duration(task_obj["name"]) for task_obj in tasks)


def execute_task(task_name, duration):
    print(f"Running {task_name} for {duration}s")
    time.sleep(duration)

    print(f"Finished {task_name}")
    return task_name

# Function to execute series of tasks
def execute_tasks(tasks):
    task_map = {task["name"]: task for task in tasks}
    wait_counting = defaultdict(int)
    task_dependents = defaultdict(list)

    for task in tasks:
            
        for taskdependency in task["dependencies"]:
            wait_counting[task["name"]] += 1
            task_dependents[taskdependency].append(task["name"])

    tasks_queue_dict = deque([
        task["name"] for task in tasks if wait_counting[task["name"]] == 0
        ])
    completed = set()
    start_time = time.time()
        
    with concurrent.futures.ThreadPoolExecutor() as executor:
        next_tasks = {}
        while tasks_queue_dict or next_tasks:
            
            while tasks_queue_dict:
                name = tasks_queue_dict.popleft()
                duration = task_map[name]["duration"]
                
                next_tasks[executor.submit(execute_task, name, duration)] = name
                
            tasks_completed, _ = concurrent.futures.wait(
                next_tasks.keys(), 
                return_when=concurrent.futures.FIRST_COMPLETED
            )
            
            for task_complete in tasks_completed:
                name = next_tasks.pop(task_complete)
                completed.add(name)
                
                for dependent in task_dependents[name]:
                    wait_counting[dependent] -= 1
                    if wait_counting[dependent] == 0:
                        tasks_queue_dict.append(dependent)
                    
    end_time = time.time()
    return end_time - start_time

# Program starting point
def main():
    parser = argparse.ArgumentParser()
    
    parser.add_argument("mode", choices=["0", "1"]) # 0: validate, 1: run
    parser.add_argument("tasks")
    args = parser.parse_args()

    with open(args.tasks, "r") as f:
        tasks = json.load(f)


    expected_time = 0
    if args.mode == "0":
        expected_time = calculate_expected_runtime(tasks)
        
        print(f"Expected total runtime: {expected_time} seconds")
    elif args.mode == "1":
        expected_time = calculate_expected_runtime(tasks)
        actual = execute_tasks(tasks)
        
        print(f"Expected runtime: {expected_time} seconds\nActual runtime: {round(actual, 2)} seconds")

    else:
        print("Invalid mode")
        

if __name__ == "__main__":
    main()
    
    

