"""
Work horse of ReusedHorseWorker (redash.tasks.worker). It loads redash and enters the application context once, writes
"r" to fd 3, then runs the jobs it reads from stdin (one line of JSON each) one after another, writing "d" to fd 3
after each. It exits when stdin is closed (the worker stopped).
"""

import json
import os
import random
import sys

from rq.executions import Execution

from redash import create_app, rq_redis_connection
from redash.models import db
from redash.tasks.worker import Worker


def main():
    app = create_app()
    with app.app_context():
        os.write(3, b"r")
        worker = None
        for line in sys.stdin:
            assignment = json.loads(line)
            os.environ["RQ_WORKER_ID"] = assignment["worker_name"]
            os.environ["RQ_EXECUTION_ID"] = assignment["execution_id"]
            if worker is None:
                worker = Worker.find_by_key(assignment["worker_key"], connection=rq_redis_connection)
                if not worker:
                    sys.exit(1)
                worker.setup_work_horse_signals()
                worker._is_horse = True
            job = worker.job_class.fetch(
                assignment["job_id"], connection=worker.connection, serializer=worker.serializer
            )
            queue = worker.queue_class(assignment["queue"], connection=worker.connection, serializer=worker.serializer)
            worker.execution = Execution.fetch(assignment["execution_id"], job.id, connection=worker.connection)
            random.seed()
            try:
                worker.perform_job(job, queue)
            finally:
                # Leave no transaction open between jobs
                db.session.remove()
            os.write(3, b"d")


if __name__ == "__main__":
    main()
