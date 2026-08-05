import asyncio
import random
import logging

from pydantic import BaseModel, Field
from typing import List, Optional

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(message)s")

MAX_TASKS = 5

class TaskModel(BaseModel):
    task_id: int = Field(..., description="Идентификатор задачи")
    duration: float = Field(..., description="Длительность выполнения задачи в секундах")

def generate_task() -> List[TaskModel]:
    tasks = []
    for i in range(100):
        task = TaskModel(
            task_id=i + 1,
            duration=round(random.uniform(0.5, 2.0), 2)
        )
        tasks.append(task)
    return tasks

async def add_task(queue: asyncio.Queue, tasks: List[TaskModel]) -> None:
    try:
        for task in tasks:
            logger.info(f"Задача: {task}")
            await queue.put(task)
            logger.info(f"Добавлено: {task}")
        await queue.put(None)
    except Exception as e:
        logger.error(f"Ошибка в корутине {add_task.__name__} - {e}")

async def worker(queue: asyncio.Queue, semaphore: asyncio.Semaphore) -> None:
    """Рабочий процесс для обработки задач из очереди.

    Args:
        queue (asyncio.Queue): Очередь задач.
        semaphore (asyncio.Semaphore): Ограничитель на количество одновременно обрабатываемых задач.
    """
    try:
        while True:
            """
            Получаем задачи из очереди
            """
            task = await queue.get()
            """
            Проверяем остались ли задачи в очереди
            """

            if check_done_tasks(task, queue):
                break

            task_id, duration = task.task_id, task.duration
            """
            Обрабатываем задачи в количестве 5 задач
            """
            async with semaphore:
                logger.info(f"Обрабатывается: {task_id}")
                await asyncio.sleep(duration)
                logger.info(f"Завершение задачи: {task_id}")
                queue.task_done()
    except Exception as e:
        logger.error(f"Ошибка в корутине {worker.__name__} - {e}")


def check_done_tasks(task: Optional[TaskModel], queue: asyncio.Queue) -> bool:
    if task is None:
        logger.info("Обработка всех задач завершена")
        queue.task_done()
        return True
    return False



async def main() -> None:
    """Основная асинхронная функция для управления задачами."""
    queue = asyncio.Queue()
    tasks = generate_task()
    await add_task(queue, tasks)
    semaphore = asyncio.Semaphore(MAX_TASKS)
    workers = [asyncio.create_task(worker(queue, semaphore)) for _ in range(MAX_TASKS)]
    await asyncio.gather(*workers)

if __name__ == "__main__":
    asyncio.run(main())
