"""Check a Step Functions definition: every path ends, and every failure is reported."""

from __future__ import annotations

import json
import os
import sys

import boto3

TERMINAL = {"Succeed", "Fail"}


def problems(definition: dict) -> list[str]:
    states = definition["States"]
    found = []
    reached, queue = set(), [definition["StartAt"]]
    while queue:
        name = queue.pop()
        if name in reached:
            continue
        reached.add(name)
        if name not in states:
            found.append(f"{name} does not exist")
            continue
        state = states[name]
        following = [state.get("Next"), state.get("Default")]
        following += [c["Next"] for c in state.get("Choices", []) + state.get("Catch", [])]
        following = [n for n in following if n]
        if not following and state["Type"] not in TERMINAL:
            found.append(f"{name} leads nowhere")
        if state["Type"] == "Task" and name != "NotifyFailure":
            catch = [c for c in state.get("Catch", []) if c["ErrorEquals"] == ["States.ALL"]]
            if not catch or catch[0]["Next"] != "NotifyFailure":
                found.append(f"{name} does not report failures")
        queue += following
    found += [f"{name} is never reached" for name in states.keys() - reached]
    return found


def main() -> int:
    """Read a definition from standard input."""
    text = sys.stdin.read()
    client = boto3.client(
        "stepfunctions",
        endpoint_url=os.environ.get("SIMULATOR_URL", "http://localhost:5000"),
        region_name="us-east-1",
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
    )
    role = "arn:aws:iam::123456789012:role/check"
    machine = client.create_state_machine(name="check", definition=text, roleArn=role)
    client.delete_state_machine(stateMachineArn=machine["stateMachineArn"])
    definition = json.loads(text)
    found = problems(definition)
    print("\n".join(found) or f"Workflow: {len(definition['States'])} states, all paths complete")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
