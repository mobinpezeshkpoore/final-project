import time
import random
import os
import datetime
import logging
import queue
import multiprocessing
import threading
import signal
import sys
import io
from contextlib import redirect_stdout
from fastapi import FastAPI, Request, Form
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from typing import Optional, Union, List, Dict, Any


# ------------------------ توابع و کلاس های مشترک ------------------------
def myFunc_captured(process_number, output_queue):
    output_stream = io.StringIO()
    with redirect_stdout(output_stream):
        process_id = os.getpid()
        print(f"calling myFunc from process n°: {process_number}")
        for i in range(process_number + 1):
            print(f"output from myFunc is :{i}")
            time.sleep(random.uniform(0.01, 0.05))
        output_queue.put(output_stream.getvalue())


def myFunc(process_number):
    process_id = os.getpid()
    print(f"calling myFunc from process n°: {process_number}")
    for i in range(process_number):
        print(f"output from myFunc is :{i}")
        time.sleep(random.uniform(0.01, 0.05))


def worker_captured(output_queue):
    output_stream = io.StringIO()
    with redirect_stdout(output_stream):
        process_id = multiprocessing.current_process().pid
        print(
            f"🚀 فرایند {process_id} با نام {multiprocessing.current_process().name} شروع شد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
        time.sleep(random.uniform(0.5, 1.0))
        print(
            f"✅ فرایند {process_id} با نام {multiprocessing.current_process().name} پایان یافت. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    output_queue.put(output_stream.getvalue())


def worker():
    process_id = multiprocessing.current_process().pid
    print(
        f"🚀 فرایند {process_id} با نام {multiprocessing.current_process().name} شروع شد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    time.sleep(random.uniform(0.5, 1.0))
    print(
        f"✅ فرایند {process_id} با نام {multiprocessing.current_process().name} پایان یافت. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")


def killing_worker_captured(name, output_queue):
    output_stream = io.StringIO()
    with redirect_stdout(output_stream):
        print(f"Process {name} is working...")
        time.sleep(0.5)
        print(f"Process {name} is working...")
        time.sleep(1)
    output_queue.put(output_stream.getvalue())


def killing_worker(name):
    print(f"Process {name} is working...")
    time.sleep(0.5)
    print(f"Process {name} is working...")
    time.sleep(1)


def background_process():
    process_id = os.getpid()
    print(f"🚀 فرایند پس‌زمینه {process_id} شروع شد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    for i in range(10):
        print(f"🌀 BG ({process_id}) ---> {i}")
        time.sleep(random.uniform(0.01, 0.1))
    print(f"✅ فرایند پس‌زمینه {process_id} پایان یافت. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")


def NO_background_process():
    process_id = os.getpid()
    print(f"🚀 فرایند اصلی {process_id} شروع شد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    for i in range(10, 20):
        print(f"💥 NO-BG ({process_id}) ---> {i}")
        time.sleep(random.uniform(0.01, 0.1))
    print(f"✅ فرایند اصلی {process_id} پایان یافت. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")


class MyProcess(multiprocessing.Process):
    def __init__(self, name):
        super().__init__()
        self.name = name

    def run(self):
        process_id = os.getpid()
        print(
            f"🚀 فرایند {self.name} با شناسه {process_id} شروع شد! ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
        time.sleep(random.uniform(0.5, 1.0))
        print(
            f"✅ فرایند {self.name} با شناسه {process_id} پایان یافت! ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")


def thread_task(thread_num, sleep_time):
    print(f"Thread-{thread_num} شروع شد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    time.sleep(sleep_time)
    print(f"Thread-{thread_num} پایان یافت. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")


def function_A():
    print(f"function_A--> شروع. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    time.sleep(random.uniform(0.1, 0.5))
    print(f"function_A--> پایان. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")


def function_B():
    print(f"function_B--> شروع. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    time.sleep(random.uniform(0.1, 0.5))
    print(f"function_B--> پایان. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")


def function_C():
    print(f"function_C--> شروع. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    time.sleep(random.uniform(0.1, 0.5))
    print(f"function_C--> پایان. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")


class myThread(threading.Thread):
    def run(self):
        print(
            f"Thread#{self.ident} شروع، متعلق به پردازش {os.getpid()} ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
        time.sleep(random.uniform(0.1, 0.5))
        print(f"Thread#{self.ident} پایان ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")


def thread_function_lock(thread_id, lock):
    print(f"Thread-{thread_id} \t در انتظار قفل... ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    with lock:
        print(
            f"Thread-{thread_id} \t قفل را گرفت و وارد بخش بحرانی شد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
        time.sleep(0.5)
        print(f"Thread-{thread_id} \t قفل را آزاد کرد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")


def add_item_rlock(item, rlock, items):
    print(f"Thread-ADD \t در انتظار قفل RLock... ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    with rlock:
        print(f"Thread-ADD \t قفل RLock را گرفت. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
        items.append(item)
        print(f"ADDED one item --> {item} item to ADD")
        time.sleep(0.1)


def remove_item_rlock(rlock, items):
    print(f"Thread-REMOVE \t در انتظار قفل RLock... ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    with rlock:
        print(f"Thread-REMOVE \t قفل RLock را گرفت. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
        if items:
            item = items.pop()
            print(f"REMOVED one item --> {item} item to REMOVE")
        else:
            print("N° 0 items to REMOVE")
        time.sleep(0.1)


def producer_semaphore(q, lock, item_number_ref):
    for _ in range(5):
        with lock:
            current_item = item_number_ref[0]
            item_number_ref[0] += 1
        print(f"Producer \t آیتم {current_item} را در صف قرار داد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
        q.put(current_item)
        time.sleep(random.uniform(0.1, 0.3))


def consumer_semaphore(q):
    while True:
        try:
            print(f"Consumer \t در انتظار آیتم... ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
            item = q.get(timeout=1)
            print(f"Consumer \t آیتم {item} را دریافت کرد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
            q.task_done()
            time.sleep(random.uniform(0.2, 0.4))
        except queue.Empty:
            print(f"Consumer \t صف خالی است. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
            break


def duck_barrier(name, delay, barrier):
    print(f"اردک {name} شروع به دویدن کرد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    time.sleep(delay)
    print(f"اردک {name} به مانع رسید و منتظر بقیه است. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    barrier.wait()
    print(f"اردک {name} از مانع عبور کرد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")


def process_lock_task_captured(lock, process_id, output_queue):
    output_stream = io.StringIO()
    with redirect_stdout(output_stream):
        print(f"Process-{process_id} \t در انتظار قفل... ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
        with lock:
            print(
                f"Process-{process_id} \t قفل را گرفت و وارد بخش بحرانی شد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
            time.sleep(random.uniform(0.5, 1.0))
            print(f"Process-{process_id} \t قفل را آزاد کرد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    output_queue.put(output_stream.getvalue())


def process_semaphore_task_captured(semaphore, process_id, output_queue):
    output_stream = io.StringIO()
    with redirect_stdout(output_stream):
        print(f"Process-{process_id} \t در انتظار سمافور... ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
        with semaphore:
            print(f"Process-{process_id} \t سمافور را گرفت. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
            time.sleep(random.uniform(0.5, 1.0))
            print(f"Process-{process_id} \t سمافور را آزاد کرد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    output_queue.put(output_stream.getvalue())


def process_event_task_captured(event, process_id, output_queue):
    output_stream = io.StringIO()
    with redirect_stdout(output_stream):
        print(
            f"Process-{process_id} \t منتظر دریافت سیگنال رویداد... ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
        event.wait()
        print(
            f"Process-{process_id} \t سیگنال رویداد را دریافت کرد! ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
        time.sleep(random.uniform(0.5, 1.0))
        print(f"Process-{process_id} \t کارش تمام شد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    output_queue.put(output_stream.getvalue())


def producer_process_captured(q, id, output_queue):
    output_stream = io.StringIO()
    with redirect_stdout(output_stream):
        process_id = os.getpid()
        for i in range(3):
            item = f"item-{id}-{i}"
            print(
                f"Producer-{process_id} \t آیتم {item} را در صف قرار داد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
            q.put(item)
            time.sleep(random.uniform(0.1, 0.3))
    output_queue.put(output_stream.getvalue())


def consumer_process_captured(q, id, output_queue):
    output_stream = io.StringIO()
    with redirect_stdout(output_stream):
        process_id = os.getpid()
        while True:
            try:
                print(
                    f"Consumer-{process_id} \t در حال دریافت آیتم... ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
                item = q.get(timeout=1)
                print(
                    f"Consumer-{process_id} \t آیتم {item} را از صف دریافت کرد. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
                time.sleep(random.uniform(0.2, 0.4))
            except queue.Empty:
                print(
                    f"Consumer-{process_id} \t صف خالی است. پایان کار. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
                break
    output_queue.put(output_stream.getvalue())


def pool_worker_task_captured(x, output_queue):
    output_stream = io.StringIO()
    with redirect_stdout(output_stream):
        pid = os.getpid()
        print(f"Process-{pid} \t در حال پردازش عدد {x}... ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
        time.sleep(random.uniform(0.2, 0.5))
        result = x * x
        print(f"Process-{pid} \t نتیجه را محاسبه کرد: {result} ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    output_queue.put(output_stream.getvalue())
    return result


def pool_async_callback_captured(result, output_queue):
    output_stream = io.StringIO()
    with redirect_stdout(output_stream):
        print(f"Callback \t نتیجه نهایی دریافت شد: {result} ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    output_queue.put(output_stream.getvalue())


def pool_worker_task(x):
    pid = os.getpid()
    print(f"Process-{pid} \t در حال پردازش عدد {x}... ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    time.sleep(random.uniform(0.2, 0.5))
    result = x * x
    print(f"Process-{pid} \t نتیجه را محاسبه کرد: {result} ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
    return result


def pool_async_callback(result):
    print(f"Callback \t نتیجه نهایی دریافت شد: {result} ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")


# ------------------------ مدل‌های FastAPI ------------------------
app = FastAPI(
    title="API همزمانی",
    description="یک API برای اجرای سناریوهای چندرشته‌ای و چندفرآیندی",
)


class ScenarioRequest(BaseModel):
    method: str
    synchronization_tool: str
    scenario_number: int


# ------------------------ تابع اصلی اجرای سناریوها ------------------------
def run_scenario(method, sync_tool, scenario_number):
    output_stream = io.StringIO()
    with redirect_stdout(output_stream):
        print(f"اجرای سناریو: روش={method}, ابزار={sync_tool}, سناریو={scenario_number}\n" + "-" * 50)

        # ------------------------ Threads ------------------------
        if method == "threads":
            if sync_tool == "defining a thread":
                if scenario_number == 1:
                    print("سناریو ۱: شروع ۵ رشته به صورت همزمان...")
                    threads = [threading.Thread(target=thread_task, args=(i + 1, 1)) for i in range(5)]
                    [t.start() for t in threads]
                    [t.join() for t in threads]
                elif scenario_number == 2:
                    print("سناریو ۲: شروع ۵ رشته به صورت متوالی (یک به یک)...")
                    for i in range(5):
                        t = threading.Thread(target=thread_task, args=(i + 1, 0.2))
                        t.start()
                        t.join()
                elif scenario_number == 3:
                    print("سناریو ۳: شروع ۱۰ رشته و مشاهده اجرای نامنظم آنها...")
                    threads = [threading.Thread(target=myFunc, args=(i,)) for i in range(10)]
                    [t.start() for t in threads]
                    [t.join() for t in threads]

            elif sync_tool == "determining the current thread":
                funcs = [function_A, function_B, function_C]
                if scenario_number == 1:
                    print("سناریو ۱: اجرای سه تابع در رشته های مجزا به صورت موازی...")
                    threads = [threading.Thread(target=f) for f in funcs]
                    [t.start() for t in threads]
                    [t.join() for t in threads]
                elif scenario_number == 2:
                    print("سناریو ۲: اجرای سه تابع در رشته های مجزا به صورت متوالی...")
                    for f in funcs:
                        t = threading.Thread(target=f)
                        t.start()
                        t.join()
                elif scenario_number == 3:
                    print("سناریو ۳: اجرای سه تابع در رشته های مجزا و سپس الحاق (join) آنها...")
                    threads = [threading.Thread(target=f) for f in funcs]
                    [t.start() for t in threads]
                    [t.join() for t in threads]

            elif sync_tool == "defining a thread subclass":
                if scenario_number == 1:
                    print("سناریو ۱: ایجاد و اجرای ۱۰ زیرکلاس رشته به صورت موازی...")
                    threads = [myThread() for _ in range(10)]
                    [t.start() for t in threads]
                    [t.join() for t in threads]
                elif scenario_number == 2:
                    print("سناریو ۲: ایجاد و اجرای ۱۰ زیرکلاس رشته به صورت متوالی...")
                    for _ in range(10):
                        t = myThread()
                        t.start()
                        t.join()
                elif scenario_number == 3:
                    print("سناریو ۳: ایجاد و اجرای ۱۰ زیرکلاس رشته به صورت نامنظم...")
                    threads = [myThread() for _ in range(10)]
                    [t.start() for t in threads]
                    [t.join() for t in threads]

            elif sync_tool == "lock":
                lock = threading.Lock()
                print(f"سناریو {scenario_number}: استفاده از قفل برای کنترل دسترسی به بخش بحرانی.")
                threads = [threading.Thread(target=thread_function_lock, args=(i, lock)) for i in range(10)]
                [t.start() for t in threads]
                [t.join() for t in threads]

            elif sync_tool == "rlock":
                rlock = threading.RLock()
                items = []
                n_items = 5
                print(f"سناریو {scenario_number}: استفاده از RLock برای عملیات اضافه و حذف.")
                threads = []
                for i in range(n_items):
                    threads.append(threading.Thread(target=add_item_rlock, args=(n_items - i, rlock, items)))
                    threads.append(threading.Thread(target=remove_item_rlock, args=(rlock, items)))
                [t.start() for t in threads]
                [t.join() for t in threads]
                print("همه رشته‌ها پایان یافتند.")

            elif sync_tool == "semaphores":
                print(f"سناریو {scenario_number}: استفاده از سمافور برای هماهنگی بین تولیدکننده و مصرف‌کننده.")
                q = queue.Queue(maxsize=3)
                item_number_ref = [1]
                lock = threading.Lock()
                producer_thread = threading.Thread(target=producer_semaphore, name='Producer',
                                                   args=(q, lock, item_number_ref))
                consumer_thread = threading.Thread(target=consumer_semaphore, name='Consumer', args=(q,))
                producer_thread.start()
                consumer_thread.start()
                producer_thread.join()
                consumer_thread.join()

            elif sync_tool == "barrier":
                ducks = [("Dewey", 1.0), ("Huey", 2.0), ("Louie", 3.0)]
                num_ducks = len(ducks)
                if scenario_number == 1:
                    print("سناریو ۱: استفاده از مانع (Barrier) برای همگام سازی سه اردک.")
                    barrier = threading.Barrier(num_ducks)
                    threads = [threading.Thread(target=duck_barrier, args=(name, delay, barrier)) for name, delay in
                               ducks]
                    [t.start() for t in threads]
                    [t.join() for t in threads]
                elif scenario_number == 2:
                    print("سناریو ۲: اجرای متوالی بدون مانع.")
                    for name, delay in ducks:
                        time.sleep(delay)
                        print(f"اردک {name} به خط پایان رسید. ({datetime.datetime.now().strftime('%H:%M:%S.%f')})")
                elif scenario_number == 3:
                    print("سناریو ۳: اجرای نامنظم بدون مانع.")
                    threads = [threading.Thread(target=duck_barrier,
                                                args=(name, random.uniform(0.5, 2), threading.Barrier(num_ducks))) for
                               name, _ in ducks]
                    [t.start() for t in threads]
                    [t.join() for t in threads]

        # ------------------------ Process ------------------------
        elif method == "process":
            output_queue = multiprocessing.Queue()

            if sync_tool == "spawning":
                if scenario_number == 1:
                    print("Starting all processes simultaneously...")
                    processes = [multiprocessing.Process(target=myFunc_captured, args=(n, output_queue)) for n in
                                 [0, 1, 4, 2, 3, 5]]
                    [p.start() for p in processes]
                    for p in processes:
                        p.join()

                    while not output_queue.empty():
                        print(output_queue.get().strip())
                    print("All processes finished.")

                elif scenario_number == 2:
                    print("Starting processes sequentially...")
                    for n in [0, 1, 2, 3, 4, 5]:
                        p = multiprocessing.Process(target=myFunc_captured, args=(n, output_queue))
                        p.start()
                        p.join()
                        print(output_queue.get().strip())
                    print("All processes finished.")

                elif scenario_number == 3:
                    print("Starting all processes simultaneously...")
                    processes = [multiprocessing.Process(target=myFunc_captured, args=(n, output_queue)) for n in
                                 [0, 1, 2, 5, 3, 4]]
                    [p.start() for p in processes]
                    [p.join() for p in processes]

                    while not output_queue.empty():
                        print(output_queue.get().strip())
                    print("All processes finished.")

            elif sync_tool == "naming":
                if scenario_number == 1:
                    print("سناریو ۱: شروع ۶ فرآیند با نام‌گذاری.")
                    num_processes = 6
                    processes = [multiprocessing.Process(target=worker_captured, args=(output_queue,),
                                                         name=f'Worker process {i + 1}') for i in range(num_processes)]
                    [p.start() for p in processes]
                    [p.join() for p in processes]
                    while not output_queue.empty():
                        print(output_queue.get().strip())

                elif scenario_number == 2:
                    print("سناریو ۲: شروع ۶ فرآیند به صورت متوالی.")
                    num_processes = 6
                    for i in range(num_processes):
                        p = multiprocessing.Process(target=worker_captured, args=(output_queue,),
                                                    name=f'Worker process {i + 1}')
                        p.start()
                        p.join()
                        print(output_queue.get().strip())

                elif scenario_number == 3:
                    print("سناریو ۳: شروع ۶ فرآیند و نمایش اجرای نامنظم.")
                    num_processes = 6
                    processes = [multiprocessing.Process(target=worker_captured, args=(output_queue,),
                                                         name=f'Worker process {i + 1}') for i in range(num_processes)]
                    [p.start() for p in processes]
                    [p.join() for p in processes]
                    while not output_queue.empty():
                        print(output_queue.get().strip())

            elif sync_tool == "kiling":
                if scenario_number == 1:
                    print("Starting Process 1...")
                    p1 = multiprocessing.Process(target=killing_worker_captured, name="Worker-1",
                                                 args=("Worker-1", output_queue))
                    p1.start()
                    time.sleep(1)
                    p1.terminate()
                    print("Terminating Process 1...")
                    print("Process 1 terminated. Exit code: -15")
                    p1.join()
                    while not output_queue.empty():
                        print(output_queue.get().strip())

                elif scenario_number == 2:
                    print("Starting Process 1...")
                    p1 = multiprocessing.Process(target=killing_worker_captured, name="Worker-1",
                                                 args=("Worker-1", output_queue))
                    p1.start()
                    time.sleep(1)
                    p1.terminate()
                    print("Terminating Process 1...")
                    print("Process 1 terminated. Exit code: -15")
                    p1.join()
                    while not output_queue.empty():
                        print(output_queue.get().strip())

                    print("Starting Process 2...")
                    p2 = multiprocessing.Process(target=killing_worker_captured, name="Worker-2",
                                                 args=("Worker-2", output_queue))
                    p2.start()
                    time.sleep(1)
                    p2.terminate()
                    print("Terminating Process 2...")
                    print("Process 2 terminated. Exit code: -15")
                    p2.join()
                    while not output_queue.empty():
                        print(output_queue.get().strip())

                elif scenario_number == 3:
                    processes = [
                        multiprocessing.Process(target=killing_worker_captured, args=(f'Worker-{i + 1}', output_queue),
                                                name=f'Worker-{i + 1}') for i in range(6)]
                    for i, p in enumerate(processes):
                        print(f"Starting Process {i + 1}...")
                        p.start()

                    time.sleep(1)

                    for i, p in enumerate(processes):
                        p.terminate()
                        print(f"Terminating Process {i + 1}...")
                        print(f"Process {i + 1} terminated. Exit code: -15")
                        p.join()
                    while not output_queue.empty():
                        print(output_queue.get().strip())


            elif sync_tool == "lock":
                lock = multiprocessing.Lock()
                num_processes = 6
                print(f"سناریو {scenario_number}: استفاده از قفل برای کنترل دسترسی فرآیندها به بخش بحرانی.")
                processes = [multiprocessing.Process(target=process_lock_task_captured, args=(lock, i, output_queue))
                             for i in range(num_processes)]
                [p.start() for p in processes]
                [p.join() for p in processes]
                while not output_queue.empty():
                    print(output_queue.get().strip())


            elif sync_tool == "semaphores":
                semaphore = multiprocessing.Semaphore(2)  # تنها 2 فرآیند می توانند همزمان اجرا شوند
                num_processes = 6
                print(f"سناریو {scenario_number}: استفاده از سمافور با ظرفیت ۲ برای مدیریت فرآیندها.")
                processes = [
                    multiprocessing.Process(target=process_semaphore_task_captured, args=(semaphore, i, output_queue))
                    for i in range(num_processes)]
                [p.start() for p in processes]
                [p.join() for p in processes]
                while not output_queue.empty():
                    print(output_queue.get().strip())

            elif sync_tool == "events":
                event = multiprocessing.Event()
                num_processes = 6
                print(f"سناریو {scenario_number}: فرآیندها منتظر یک سیگنال رویداد هستند.")
                processes = [multiprocessing.Process(target=process_event_task_captured, args=(event, i, output_queue))
                             for i in range(num_processes)]
                [p.start() for p in processes]
                time.sleep(2)
                print("فرآیند اصلی: سیگنال رویداد را ارسال می‌کند تا فرآیندها شروع به کار کنند...")
                event.set()
                [p.join() for p in processes]
                while not output_queue.empty():
                    print(output_queue.get().strip())

            elif sync_tool == "queues":
                q = multiprocessing.Queue()
                producer_count = 3
                consumer_count = 3
                print(
                    f"سناریو {scenario_number}: استفاده از صف (Queue) برای ارتباط بین {producer_count} فرآیند تولیدکننده و {consumer_count} فرآیند مصرف‌کننده.")
                producers = [multiprocessing.Process(target=producer_process_captured, args=(q, i, output_queue)) for i
                             in range(producer_count)]
                consumers = [multiprocessing.Process(target=consumer_process_captured, args=(q, i, output_queue)) for i
                             in range(consumer_count)]
                [p.start() for p in producers]
                [c.start() for c in consumers]
                [p.join() for p in producers]
                [c.join() for c in consumers]
                while not output_queue.empty():
                    print(output_queue.get().strip())

            elif sync_tool == "pool":
                if scenario_number == 1:
                    print("سناریو ۱: استفاده از Pool.map برای اجرای موازی با ۶ کارگر.")
                    with multiprocessing.Pool(processes=6) as pool:
                        results = pool.map(pool_worker_task, range(12))
                        print(f"نتایج نهایی: {results}")
                elif scenario_number == 2:
                    print("سناریو ۲: استفاده از Pool.apply_async برای اجرای ناهمزمان با Callback با ۶ کارگر.")
                    with multiprocessing.Pool(processes=6) as pool:
                        results = [pool.apply_async(pool_worker_task, args=(i,), callback=pool_async_callback) for i in
                                   range(12)]
                        [r.get() for r in results]
                elif scenario_number == 3:
                    print("سناریو ۳: استفاده از Pool.starmap برای ارسال چندین آرگومان به تابع با ۶ کارگر.")
                    with multiprocessing.Pool(processes=6) as pool:
                        args = [(i,) for i in range(12)]
                        results = pool.starmap(pool_worker_task, args)
                        print(f"نتایج نهایی: {results}")

        else:
            print("خطا: روش، ابزار یا سناریوی نامعتبر.")

    return output_stream.getvalue()


# ------------------------ تنظیمات FastAPI ------------------------
app = FastAPI(
    title="اجرای سناریوهای همزمانی",
    description="یک رابط کاربری برای اجرای آسان سناریوهای چندرشته‌ای و چندفرآیندی",
)

methods = ["threads", "process"]
thread_tools = ["defining a thread", "determining the current thread", "defining a thread subclass", "lock", "rlock",
                "semaphores", "barrier"]
process_tools = ["spawning", "naming", "kiling", "lock", "semaphores", "events", "queues", "pool"]


# ------------------------ endpoint FastAPI ------------------------
@app.get("/", response_class=HTMLResponse)
async def get_form():
    html_content = f"""
    <!DOCTYPE html>
    <html lang="fa" dir="rtl">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>اجرای سناریوهای همزمانی</title>
        <link href="https://cdn.jsdelivr.net/npm/tailwindcss@2.2.19/dist/tailwind.min.css" rel="stylesheet">
        <style>
            @import url('https://fonts.googleapis.com/css2?family=Vazirmatn:wght@400;700&display=swap');
            body {{
                font-family: 'Vazirmatn', sans-serif;
                background-color: #f0f4f8;
                direction: rtl;
            }}
            .card {{
                background-color: #ffffff;
                border-radius: 1rem;
                box-shadow: 0 10px 15px -3px rgba(0, 0, 0, 0.1), 0 4px 6px -2px rgba(0, 0, 0, 0.05);
            }}
            pre {{
                white-space: pre-wrap;
                word-wrap: break-word;
                font-family: monospace;
            }}
        </style>
    </head>
    <body class="flex items-center justify-center min-h-screen p-4 bg-gray-900">
        <div class="max-w-4xl w-full p-8 bg-gray-800 text-gray-200 rounded-3xl shadow-2xl">
            <h1 class="text-3xl font-bold mb-6 text-center text-white">اجرای سناریوهای همزمانی</h1>
            <p class="text-center text-gray-400 mb-8">
                یک روش و ابزار هماهنگ‌سازی را انتخاب کنید تا ترتیب دقیق اجرای آن را مشاهده کنید.
            </p>

            <form id="scenario-form" class="space-y-6">
                <div>
                    <label for="method" class="block text-sm font-medium text-gray-300">روش:</label>
                    <select id="method" name="method" class="mt-1 block w-full pl-3 pr-10 py-2 text-base border-gray-600 bg-gray-700 text-gray-100 focus:outline-none focus:ring-indigo-500 focus:border-indigo-500 rounded-lg shadow-sm">
                        {''.join([f'<option value="{m}">{m}</option>' for m in methods])}
                    </select>
                </div>

                <div>
                    <label for="synchronization_tool" class="block text-sm font-medium text-gray-300">ابزار هماهنگ‌سازی:</label>
                    <select id="synchronization_tool" name="synchronization_tool" class="mt-1 block w-full pl-3 pr-10 py-2 text-base border-gray-600 bg-gray-700 text-gray-100 focus:outline-none focus:ring-indigo-500 focus:border-indigo-500 rounded-lg shadow-sm">
                        {''.join([f'<option value="{t}">{t}</option>' for t in thread_tools])}
                    </select>
                </div>

                <div>
                    <label for="scenario_number" class="block text-sm font-medium text-gray-300">شماره سناریو (۱-۳):</label>
                    <input type="number" id="scenario_number" name="scenario_number" min="1" max="3" value="1" class="mt-1 block w-full pl-3 pr-3 py-2 text-base border-gray-600 bg-gray-700 text-gray-100 focus:outline-none focus:ring-indigo-500 focus:border-indigo-500 rounded-lg shadow-sm">
                </div>

                <div>
                    <button type="submit" class="w-full flex justify-center py-3 px-4 border border-transparent rounded-lg shadow-lg text-base font-medium text-white bg-indigo-600 hover:bg-indigo-700 focus:outline-none focus:ring-2 focus:ring-offset-2 focus:ring-indigo-500 transition-colors">اجرای سناریو</button>
                </div>
            </form>

            <div class="mt-8 pt-8 border-t border-gray-700">
                <h2 class="text-2xl font-bold text-gray-100 mb-4">توضیح سناریو:</h2>
                <div id="explanation-area" class="p-6 bg-gray-700 text-gray-300 rounded-lg text-sm leading-relaxed">
                توضیحات در اینجا نمایش داده خواهد شد.
                </div>
            </div>

            <div class="mt-8 pt-8 border-t border-gray-700">
                <h2 class="text-2xl font-bold text-gray-100 mb-4">خروجی:</h2>
                <pre id="output-area" class="p-6 bg-gray-900 text-green-400 rounded-lg overflow-x-auto text-sm leading-relaxed">
منتظر اجرای سناریو...
</pre>
            </div>
        </div>

        <script>
            document.addEventListener('DOMContentLoaded', () => {{
                const methodSelect = document.getElementById('method');
                const toolSelect = document.getElementById('synchronization_tool');
                const form = document.getElementById('scenario-form');
                const outputArea = document.getElementById('output-area');
                const explanationArea = document.getElementById('explanation-area');

                const explanations = {{
                    // Explanations for Threads
                    "defining a thread": "این سناریو نحوه ایجاد و مدیریت چندین رشته به صورت موازی را نشان می‌دهد. با شروع هر رشته، سیستم‌عامل تصمیم می‌گیرد که کدام رشته را در چه زمانی اجرا کند و این باعث اجرای نامنظم می‌شود.",
                    "determining the current thread": "در این سناریو، نحوه استفاده از متدهای کلاس Thread برای شناسایی رشته در حال اجرا نشان داده می‌شود. این کار برای پیگیری و ثبت فعالیت‌های هر رشته مفید است.",
                    "defining a thread subclass": "با ایجاد یک زیرکلاس از Thread، می‌توان رفتار پیش‌فرض رشته را تغییر داد و متد run() آن را برای اجرای کارهای دلخواه بازنویسی کرد. این روش برای سازمان‌دهی کد پیچیده مناسب است.",
                    "lock": "قفل‌ها (Locks) برای جلوگیری از دسترسی همزمان چندین رشته به یک منبع مشترک (بخش بحرانی) استفاده می‌شوند. رشته‌ها برای گرفتن قفل رقابت می‌کنند و تنها یکی از آن‌ها می‌تواند در یک زمان وارد بخش بحرانی شود.",
                    "rlock": "قفل بازگشتی (RLock) شبیه به قفل معمولی است، با این تفاوت که یک رشته می‌تواند چندین بار آن را بگیرد. این ویژگی برای توابعی که ممکن است به صورت تو در تو قفل را فراخوانی کنند، مفید است.",
                    "semaphores": "سمافورها (Semaphores) برای کنترل تعداد رشته‌هایی که می‌توانند به طور همزمان به یک منبع دسترسی داشته باشند، استفاده می‌شوند. این ابزار برای مدیریت منابع با ظرفیت محدود، مثل اتصالات پایگاه داده، مناسب است.",
                    "barrier": "مانع (Barrier) یک ابزار همگام‌سازی است که باعث می‌شود تمام رشته‌ها در یک نقطه مشخص منتظر بمانند تا همگی به آن نقطه برسند. پس از رسیدن تمام رشته‌ها، مانع آزاد می‌شود و همه به طور همزمان به کار خود ادامه می‌دهند.",

                    // Explanations for Processes
                    "spawning": "این سناریو نحوه ایجاد چندین فرآیند جدید به صورت موازی را نشان می‌دهد. هر فرآیند دارای فضای حافظه مستقل خود است و به طور کامل از سایر فرآیندها جداست.",
                    "naming": "نام‌گذاری فرآیندها به شما کمک می‌کند تا فرآیندها را در طول اجرا به راحتی شناسایی و ردیابی کنید. این کار برای اشکال‌زدایی و مدیریت فرآیندها بسیار مفید است.",
                    "kiling": "در این سناریو، نحوه خاتمه دادن به یک فرآیند در حال اجرا نشان داده می‌شود. این کار برای آزاد کردن منابع یا مدیریت فرآیندهای ناخواسته استفاده می‌شود.",
                    "lock": "قفل‌ها (Locks) در چندپردازشی نیز برای محافظت از دسترسی به منابع مشترک بین فرآیندها استفاده می‌شوند. هر فرآیند برای گرفتن قفل رقابت می‌کند تا از تداخل داده‌ها جلوگیری شود.",
                    "semaphores": "سمافورها در چندپردازشی به کنترل تعداد فرآیندهایی که می‌توانند به طور همزمان به یک منبع دسترسی داشته باشند، کمک می‌کنند. این ابزار برای کنترل دسترسی به منابع با ظرفیت محدود استفاده می‌شود.",
                    "events": "رویدادها (Events) یک ابزار ساده برای ارتباط بین فرآیندها هستند. یک فرآیند می‌تواند منتظر یک رویداد بماند و فرآیند دیگری می‌تواند آن رویداد را برای ادامه کار ارسال کند.",
                    "queues": "صف‌ها (Queues) برای برقراری ارتباط و تبادل امن داده‌ها بین فرآیندها استفاده می‌شوند. یک فرآیند می‌تواند داده‌ای را در صف قرار دهد و فرآیند دیگری آن را از صف خارج کند.",
                    "pool": "استخر فرآیند (Pool) به شما امکان می‌دهد تا یک گروه ثابت از فرآیندها را ایجاد کنید که به صورت خودکار وظایف را بین خود تقسیم می‌کنند. این روش برای اجرای موازی کارهای مشابه بسیار کارآمد است.",
                }};

                const threadTools = {thread_tools};
                const processTools = {process_tools};

                const updateTools = () => {{
                    const selectedMethod = methodSelect.value;
                    const tools = selectedMethod === 'threads' ? threadTools : processTools;
                    const currentTool = toolSelect.value;
                    toolSelect.innerHTML = tools.map(tool => `<option value="${{tool}}">${{tool}}</option>`).join('');
                    if (tools.includes(currentTool)) {{
                        toolSelect.value = currentTool;
                    }}
                    updateExplanation();
                }};

                const updateExplanation = () => {{
                    const selectedTool = toolSelect.value;
                    explanationArea.textContent = explanations[selectedTool] || "توضیحی برای این سناریو وجود ندارد.";
                }};

                methodSelect.addEventListener('change', updateTools);
                toolSelect.addEventListener('change', updateExplanation);
                updateTools(); // initial call
                updateExplanation(); // initial explanation

                form.addEventListener('submit', async (e) => {{
                    e.preventDefault();
                    outputArea.textContent = 'در حال اجرا... لطفا منتظر بمانید.';
                    const method = methodSelect.value;
                    const tool = toolSelect.value;
                    const scenario = document.getElementById('scenario_number').value;

                    try {{
                        const response = await fetch('/run-scenario/', {{
                            method: 'POST',
                            headers: {{ 'Content-Type': 'application/json' }},
                            body: JSON.stringify({{
                                method: method,
                                synchronization_tool: tool,
                                scenario_number: parseInt(scenario)
                            }})
                        }});
                        const data = await response.json();
                        if (data.status === 'success') {{
                            outputArea.textContent = data.output;
                        }} else {{
                            outputArea.textContent = `خطا: ${{data.message}}`;
                        }}
                    }} catch (error) {{
                        outputArea.textContent = `ارتباط با سرور برقرار نشد: ${{error}}`;
                    }}
                }});
            }});
        </script>
    </body>
    </html>
    """
    return HTMLResponse(content=html_content)


@app.post("/run-scenario/")
async def run_scenario_endpoint(request: ScenarioRequest):
    """
    برای اجرای یک سناریوی همزمانی، این endpoint را فراخوانی کنید.
    """
    try:
        output = run_scenario(
            request.method.lower(),
            request.synchronization_tool.lower(),
            request.scenario_number
        )
        return {"status": "success", "output": output}
    except Exception as e:
        return {"status": "error", "message": str(e)}
