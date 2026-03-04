#!/usr/bin/env python3
"""
Supervisor 强壮版调度器
负责加载 plan.json、构建 DAG、并发调度 Worker、持久化状态、自动清理
"""

import asyncio
import json
import subprocess
import os
import shutil
import signal
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Optional, Set
import sys
import logging
from enum import Enum


class TaskStatus(Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    RETRYING = "RETRYING"


# 配置常量
MAX_CONCURRENT_WORKERS = 2
WORKER_TIMEOUT = 600
MAX_RETRIES = 2
RETRY_DELAY = 5


class DispatcherPro:
    def __init__(self):
        self.base_dir = Path.home() / "zhiwei-ops"
        self.plan_path = self.base_dir / "plan.json"
        self.state_path = self.base_dir / "task_state.json"
        self.archive_dir = self.base_dir / "archive"
        self.worktree_base = Path("/tmp/zhiwei-worktrees")

        self.semaphore = asyncio.Semaphore(MAX_CONCURRENT_WORKERS)
        self.logger = self._setup_logger()

    def _setup_logger(self):
        logger = logging.getLogger("DispatcherPro")
        logger.setLevel(logging.INFO)
        handler = logging.StreamHandler()
        formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        return logger

    async def load_plan(self) -> List[Dict]:
        """加载 plan.json"""
        if not self.plan_path.exists():
            self.logger.info("未找到计划文件 plan.json")
            return []

        with open(self.plan_path, 'r', encoding='utf-8') as f:
            plan = json.load(f)
        return plan

    def build_dag(self, plan: List[Dict]) -> List[List[int]]:
        """
        从 depends_on 构建 DAG，返回拓扑排序后的分批执行列表
        """
        # 构建邻接表和入度表
        graph = {task['id']: [] for task in plan}
        indegree = {task['id']: 0 for task in plan}

        for task in plan:
            task_id = task['id']
            for dep in task.get('depends_on', []):
                if dep in graph:
                    graph[dep].append(task_id)
                    indegree[task_id] += 1

        # 拓扑排序 - Kahn算法
        queue = [task_id for task_id, degree in indegree.items() if degree == 0]
        batches = []

        while queue:
            batch = queue[:]
            next_queue = []

            for task_id in batch:
                for neighbor in graph[task_id]:
                    indegree[neighbor] -= 1
                    if indegree[neighbor] == 0:
                        next_queue.append(neighbor)

            batches.append(batch)
            queue = next_queue

        # 检查是否有环
        remaining = sum(indegree.values())
        if remaining > 0:
            raise ValueError("检测到依赖环，无法执行")

        return batches

    async def load_state(self) -> Dict[str, str]:
        """从 task_state.json 加载任务状态"""
        if not self.state_path.exists():
            return {}

        try:
            with open(self.state_path, 'r', encoding='utf-8') as f:
                return json.load(f)
        except json.JSONDecodeError:
            self.logger.warning("task_state.json 格式错误，使用默认状态")
            return {}

    async def save_state(self, states: Dict[str, str]):
        """保存任务状态到 task_state.json"""
        with open(self.state_path, 'w', encoding='utf-8') as f:
            json.dump(states, f, ensure_ascii=False, indent=2)

    async def cleanup_worktree(self, task_id: int):
        """清理 worktree，确保不会留下僵尸目录"""
        worktree_path = self.worktree_base / str(task_id)
        if worktree_path.exists():
            try:
                shutil.rmtree(worktree_path)
                self.logger.info(f"已清理 worktree: {worktree_path}")
            except Exception as e:
                self.logger.error(f"清理 worktree 失败 {worktree_path}: {e}")

    async def run_worker(self, task_id: int, task_desc: str, task_index: int):
        """单个 Worker 执行流程"""
        async with self.semaphore:
            retries = 0
            while retries <= MAX_RETRIES:
                try:
                    self.logger.info(f"[{task_index}] 开始执行任务 #{task_id}: {task_desc[:50]}...")

                    # 准备工作区
                    worktree_path = self.worktree_base / str(task_id)
                    await self.cleanup_worktree(task_id)  # 清理残留

                    # 创建分支名
                    branch_name = f"opus/{task_id}"

                    # 创建 worktree
                    cmd_create = ["git", "worktree", "add", "-b", branch_name, str(worktree_path)]
                    proc_create = await asyncio.create_subprocess_exec(
                        *cmd_create,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE
                    )
                    _, stderr_create = await asyncio.wait_for(proc_create.communicate(), timeout=60)

                    if proc_create.returncode != 0:
                        raise RuntimeError(f"创建 worktree 失败: {stderr_create.decode()}")

                    # 执行 claude -p 命令
                    worker_prompt = f"请实现以下任务:\n\n{task_desc}\n\n注意：请专注于完成这个具体任务，避免添加不必要的功能或修改无关文件。"

                    cmd_claude = [
                        "claude", "-p", worker_prompt,
                        "--model", "qwen3-coder-plus",
                        "--allowedTools", "Edit,Write,Read,Bash"
                    ]

                    proc_claude = await asyncio.create_subprocess_exec(
                        *cmd_claude,
                        cwd=str(worktree_path),
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE
                    )

                    try:
                        stdout, stderr = await asyncio.wait_for(proc_claude.communicate(), timeout=WORKER_TIMEOUT)

                        if proc_claude.returncode == 0:
                            # 提交更改
                            cmd_add = ["git", "add", "."]
                            proc_add = await asyncio.create_subprocess_exec(
                                *cmd_add,
                                cwd=str(worktree_path),
                                stdout=asyncio.subprocess.PIPE,
                                stderr=asyncio.subprocess.PIPE
                            )
                            _, _ = await asyncio.wait_for(proc_add.communicate(), timeout=30)

                            commit_msg = f"feat(opus/{task_id}): {task_desc[:50]}...\n\nCo-authored-by: Claude Opus 4.6 <noreply@anthropic.com>"
                            cmd_commit = ["git", "commit", "-m", commit_msg]
                            proc_commit = await asyncio.create_subprocess_exec(
                                *cmd_commit,
                                cwd=str(worktree_path),
                                stdout=asyncio.subprocess.PIPE,
                                stderr=asyncio.subprocess.PIPE
                            )
                            _, _ = await asyncio.wait_for(proc_commit.communicate(), timeout=30)

                            self.logger.info(f"[{task_index}] 任务 #{task_id} 成功完成")
                            return True
                        else:
                            self.logger.error(f"[{task_index}] 任务 #{task_id} 执行失败: {stderr.decode()}")
                            if retries < MAX_RETRIES:
                                self.logger.info(f"[{task_index}] 任务 #{task_id} 将重试，延迟 {RETRY_DELAY}s...")
                                await asyncio.sleep(RETRY_DELAY)
                                retries += 1
                            else:
                                self.logger.error(f"[{task_index}] 任务 #{task_id} 已达到最大重试次数")
                                return False

                    except asyncio.TimeoutError:
                        self.logger.error(f"[{task_index}] 任务 #{task_id} 执行超时 ({WORKER_TIMEOUT}s)")
                        proc_claude.terminate()
                        try:
                            await asyncio.wait_for(proc_claude.wait(), timeout=10)
                        except asyncio.TimeoutError:
                            proc_claude.kill()
                        if retries < MAX_RETRIES:
                            self.logger.info(f"[{task_index}] 任务 #{task_id} 将重试，延迟 {RETRY_DELAY}s...")
                            await asyncio.sleep(RETRY_DELAY)
                            retries += 1
                        else:
                            return False

                except Exception as e:
                    self.logger.error(f"[{task_index}] 任务 #{task_id} 发生异常: {e}")
                    if retries < MAX_RETRIES:
                        self.logger.info(f"[{task_index}] 任务 #{task_id} 将重试，延迟 {RETRY_DELAY}s...")
                        await asyncio.sleep(RETRY_DELAY)
                        retries += 1
                    else:
                        return False
                finally:
                    # 确保清理 worktree
                    await self.cleanup_worktree(task_id)

    async def supervisor(self):
        """主调度循环"""
        plan = await self.load_plan()
        if not plan:
            self.logger.info("没有找到计划文件，调度器退出")
            return

        # 初始化任务状态
        task_states = await self.load_state()
        for task in plan:
            task_id = str(task['id'])
            if task_id not in task_states:
                task_states[task_id] = TaskStatus.PENDING.value

        await self.save_state(task_states)

        # 构建 DAG
        batches = self.build_dag(plan)
        self.logger.info(f"计划分解为 {len(batches)} 个批次执行")

        for batch_idx, batch in enumerate(batches):
            self.logger.info(f"执行第 {batch_idx + 1}/{len(batches)} 批次: {[task_id for task_id in batch]}")

            # 准备任务列表
            tasks_to_run = []
            for task_id in batch:
                task_data = next((t for t in plan if t['id'] == task_id), None)
                if task_data:
                    # 检查前置任务是否完成
                    deps_satisfied = True
                    for dep_id in task_data.get('depends_on', []):
                        dep_state = task_states.get(str(dep_id), TaskStatus.PENDING.value)
                        if dep_state != TaskStatus.COMPLETED.value:
                            deps_satisfied = False
                            break

                    if deps_satisfied:
                        tasks_to_run.append((task_id, task_data['desc'], len(tasks_to_run)))
                    else:
                        self.logger.warning(f"任务 #{task_id} 的前置依赖未满足，跳过")
                        continue

            if not tasks_to_run:
                continue

            # 并发执行当前批次任务
            coroutines = [self.run_worker(task_id, task_desc, idx) for task_id, task_desc, idx in tasks_to_run]
            results = await asyncio.gather(*coroutines, return_exceptions=True)

            # 更新状态
            for i, (task_id, _, _) in enumerate(tasks_to_run):
                if isinstance(results[i], Exception):
                    self.logger.error(f"任务 #{task_id} 发生异常: {results[i]}")
                    task_states[str(task_id)] = TaskStatus.FAILED.value
                elif results[i]:
                    task_states[str(task_id)] = TaskStatus.COMPLETED.value
                else:
                    task_states[str(task_id)] = TaskStatus.FAILED.value

            await self.save_state(task_states)

        # 检查最终结果
        completed_count = sum(1 for state in task_states.values() if state == TaskStatus.COMPLETED.value)
        total_count = len(task_states)
        self.logger.info(f"调度完成: {completed_count}/{total_count} 任务成功")

        # 生成合并命令提示
        if completed_count > 0:
            branch_names = [f"opus/{task_id}" for task_id, state in task_states.items()
                           if state == TaskStatus.COMPLETED.value]
            if branch_names:
                merge_cmd = f"git merge {' '.join(branch_names)}"
                self.logger.info(f"合并建议: {merge_cmd}")

    async def archive_plan(self):
        """归档 plan.json 到 archive 目录"""
        if self.plan_path.exists():
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            archived_path = self.archive_dir / f"plan_{timestamp}.json"
            shutil.copy2(self.plan_path, archived_path)
            self.logger.info(f"计划已归档至: {archived_path}")

    async def main(self):
        """主入口函数"""
        print("="*60)
        print("🤖 Supervisor 强壮版调度器 (DispatcherPro) v1.0")
        print("="*60)

        try:
            await self.supervisor()

            # 归档 plan.json
            await self.archive_plan()

        except KeyboardInterrupt:
            self.logger.info("收到中断信号，正在清理资源...")
        except Exception as e:
            self.logger.error(f"调度器发生错误: {e}")
            raise
        finally:
            # 确保清理残留 worktree
            worktrees_dir = self.worktree_base
            if worktrees_dir.exists():
                for item in worktrees_dir.iterdir():
                    if item.is_dir():
                        await self.cleanup_worktree(int(item.name))
            print("调度器退出")


async def main():
    dispatcher = DispatcherPro()
    await dispatcher.main()


if __name__ == "__main__":
    asyncio.run(main())