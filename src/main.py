import asyncio
import random
import logging

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO,
    format="%(message)s")

def generate_task():
    tasks = []
    for i in range(100):
        task = {
            "task_id": i + 1,
            "duration": round(random.uniform(0.5, 2.0), 2)
        }
        tasks.append(task)
    return tasks



async def add_task(queue, tasks):
    try:
        for task in tasks:
            logger.info(f"Задача: {task}")
            await queue.put(task)
            logger.info(f"Добавлено: {task}")
            await asyncio.sleep(random.uniform(0.5, 2.0))
        await queue.put(None)
    except Exception as e:
        logger.error(f"Ошибка в корутине {add_task.__name__} - {e}")


async def worker(queue, semaphore):
    try:
        while True:
            task = await queue.get()
            if task is None:
                logger.info("Обработка всех задач завершена")
                queue.task_done()
                break
            task_id, duration = task["task_id"],task["duration"]
            async with semaphore:
                logger.info(f"Обрабатывается: {task_id}")
                await asyncio.sleep(duration)
                logger.info(f"Завершение задачи: {task_id}")

    except Exception as e:
        logger.error(f"Ошибка в корутине {worker.__name__} - {e}")




async def main():
    queue = asyncio.Queue()
    tasks = generate_task()
    await add_task(queue, tasks)
    semaphore = asyncio.Semaphore(5)
    workers = [asyncio.create_task(worker(queue, semaphore)) for _ in range(5)]
    await asyncio.gather(*workers)

if __name__ == "__main__":
    asyncio.run(main())