"""Exécuteur de tâches pipeline déclenché depuis la console web.

Fonctionne dans deux contextes :
  - backend lancé sur l'hôte (dev) : docker CLI + dépôt local ;
  - backend conteneurisé : le dépôt est monté sur /project et le socket Docker
    de l'hôte est monté ; les tâches réutilisent les scripts validés du projet
    (docker compose --project-directory <chemin hôte>).

Chaque tâche est définie par rôle (backend/app/tasks/<membre>.py) et exécutée
en arrière-plan avec journalisation. Une seule exécution à la fois.
"""
from __future__ import annotations

import os
import re
import shutil
import subprocess
import threading
import time
from pathlib import Path
from typing import Any

from app import tasks as registry

INFRA_SERVICES = [
    "namenode",
    "datanode",
    "spark-master",
    "spark-worker",
    "hive-metastore",
    "hiveserver2",
    "hbase",
]

JOB_IMAGES = [
    ("maintenance-predictive/spark-jobs:latest", "deploy/docker/spark/Dockerfile"),
    ("maintenance-predictive/pig:latest", "deploy/docker/pig/Dockerfile"),
]

LOG_TAIL = 160


def repo_root() -> Path:
    env = os.environ.get("PROJECT_DIR")
    if env and Path(env).is_dir():
        return Path(env)
    if Path("/project/docker-compose.yml").is_file():
        return Path("/project")
    return Path(__file__).resolve().parents[2]


def _unescape_mount(path: str) -> str:
    return re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), path)


def host_project_dir() -> str:
    """Chemin du dépôt côté hôte (via docker inspect du montage /project)."""
    env = os.environ.get("HOST_PROJECT_DIR")
    root = str(repo_root())
    if env:
        return env
    if root == "/project" and docker_available():
        container = os.environ.get("HOSTNAME") or os.uname().nodename
        try:
            out = subprocess.run(
                [
                    "docker", "inspect", "-f",
                    '{{range .Mounts}}{{if eq .Destination "/project"}}{{.Source}}{{end}}{{end}}',
                    container,
                ],
                capture_output=True, text=True, timeout=10,
            )
            source = out.stdout.strip()
            if out.returncode == 0 and source and source.startswith("/"):
                return source
        except Exception:  # noqa: BLE001
            pass
    try:
        mountinfo = Path("/proc/self/mountinfo").read_text(encoding="utf-8")
        for line in mountinfo.splitlines():
            parts = line.split(" ")
            if len(parts) > 4 and parts[4] == root:
                candidate = _unescape_mount(parts[3])
                if candidate.startswith("/") and not candidate.startswith("/@"):
                    return candidate
    except OSError:
        pass
    return root


def docker_available() -> bool:
    if os.environ.get("MP_DISABLE_DOCKER") == "1":
        return False
    return bool(shutil.which("docker")) and Path("/var/run/docker.sock").exists()


def _host_owner_ids() -> tuple[int, int]:
    try:
        st = os.stat(repo_root())
        if st.st_uid != 0 or st.st_gid != 0:
            return st.st_uid, st.st_gid
    except OSError:
        pass
    return os.getuid(), os.getgid()


class Runner:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._running = False
        self._mode: str | None = None
        self._current: str | None = None
        self._log: list[str] = []
        self._state: dict[str, dict[str, Any]] = {
            task["id"]: {
                "status": "idle",
                "started_at": None,
                "finished_at": None,
                "duration": 0.0,
                "exit_code": None,
                "detail": "",
                "lines": [],
            }
            for task in registry.TASKS
        }

    # -- état ---------------------------------------------------------------
    def busy(self) -> bool:
        return self._running

    def snapshot(self) -> dict[str, Any]:
        tasks = []
        for task in registry.TASKS:
            st = self._state[task["id"]]
            tasks.append(
                {
                    **{k: task[k] for k in ("id", "title", "description", "owner", "area") if k in task},
                    "long": bool(task.get("long")),
                    "status": st["status"],
                    "started_at": st["started_at"],
                    "finished_at": st["finished_at"],
                    "duration": round(st["duration"], 1),
                    "exit_code": st["exit_code"],
                    "detail": st["detail"],
                    "lines": list(st["lines"][-40:]),
                }
            )
        return {
            "available": docker_available(),
            "repo_root": str(repo_root()),
            "host_project_dir": host_project_dir(),
            "running": self._running,
            "mode": self._mode,
            "current": self._current,
            "log": list(self._log[-LOG_TAIL:]),
            "owners": registry.OWNERS,
            "tasks": tasks,
            "order": {
                "sample": registry.pipeline_steps("sample"),
                "full": registry.pipeline_steps("full"),
            },
        }

    # -- helpers d'exécution ------------------------------------------------
    def _wrapper_dir(self) -> Path:
        docker_bin = shutil.which("docker") or "/usr/local/bin/docker"
        target = Path("/tmp/mp-pipeline-bin")
        target.mkdir(parents=True, exist_ok=True)
        wrapper = target / "docker"
        script = (
            "#!/bin/sh\n"
            'if [ "$1" = "compose" ]; then\n'
            "  shift\n"
            "  has_f=0; has_pd=0\n"
            '  for a in "$@"; do\n'
            '    [ "$a" = "-f" ] && has_f=1\n'
            '    [ "$a" = "--project-directory" ] && has_pd=1\n'
            "  done\n"
            '  CF="${PROJECT_DIR:-/project}/docker-compose.yml"\n'
            '  NP="${PROJECT_DIR:-/project}/deploy/dokploy/docker-compose.infra-noports.yml"\n'
            '  strip=0\n'
            '  if [ "${MP_STRIP_INFRA_PORTS:-0}" = "1" ] && [ -f "$NP" ]; then strip=1; fi\n'
            '  if [ "$has_f" = "1" ]; then\n'
            '    if [ "$has_pd" = "1" ]; then exec ' + f'"{docker_bin}"' + ' compose "$@"; fi\n'
            '    exec ' + f'"{docker_bin}"' + ' compose --project-directory "$HOST_PROJECT_DIR" "$@";\n'
            "  fi\n"
            '  if [ "$has_pd" = "1" ]; then\n'
            '    if [ "$strip" = "1" ]; then exec ' + f'"{docker_bin}"' + ' compose -f "$CF" -f "$NP" "$@"; fi\n'
            '    exec ' + f'"{docker_bin}"' + ' compose -f "$CF" "$@";\n'
            "  fi\n"
            '  if [ "$strip" = "1" ]; then\n'
            '    exec ' + f'"{docker_bin}"' + ' compose -f "$CF" -f "$NP" --project-directory "$HOST_PROJECT_DIR" "$@";\n'
            "  fi\n"
            '  exec ' + f'"{docker_bin}"' + ' compose -f "$CF" --project-directory "$HOST_PROJECT_DIR" "$@";\n'
            "fi\n"
            f'exec "{docker_bin}" "$@"\n'
        )
        if not wrapper.exists() or wrapper.read_text(encoding="utf-8") != script:
            wrapper.write_text(script, encoding="utf-8")
            wrapper.chmod(0o755)
        return target

    def _env(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        uid, gid = _host_owner_ids()
        env = dict(os.environ)
        env["HOST_PROJECT_DIR"] = host_project_dir()
        env["PROJECT_DIR"] = str(repo_root())
        env["HOST_UID"] = str(uid)
        env["HOST_GID"] = str(gid)
        env["PATH"] = f"{self._wrapper_dir()}:{env.get('PATH', '')}"
        if extra:
            env.update({str(k): str(v) for k, v in extra.items()})
        return env

    def _append(self, target: list[str], text: str) -> None:
        for line in text.splitlines():
            target.append(line)
        del target[:-LOG_TAIL]

    def _stream(self, argv: list[str], env: dict[str, str], target: list[str]) -> int:
        proc = subprocess.Popen(
            argv,
            cwd=str(repo_root()),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        assert proc.stdout is not None
        for line in proc.stdout:
            self._append(target, line.rstrip("\n"))
        return proc.wait()

    def _compose(self, args: list[str], env: dict[str, str], target: list[str]) -> int:
        argv = ["docker", "compose", "-f", str(repo_root() / "docker-compose.yml")]
        override = repo_root() / "deploy/dokploy/docker-compose.infra-noports.yml"
        if os.environ.get("MP_STRIP_INFRA_PORTS") == "1" and override.is_file():
            argv += ["-f", str(override)]
        argv += [
            "--project-directory", host_project_dir(),
            "-p", "maintenance-predictive",
            *args,
        ]
        return self._stream(argv, env, target)

    # -- infrastructure -----------------------------------------------------
    def _ensure_infra(self, env: dict[str, str], target: list[str]) -> None:
        if not docker_available():
            raise RuntimeError(
                "Docker n'est pas disponible dans ce backend (/var/run/docker.sock ou CLI absent). "
                "Lancez la plateforme via docker compose pour exécuter le pipeline depuis l'interface."
            )
        self._append(target, "[infra] démarrage HDFS / Spark / Hive / HBase…")
        code = self._compose(["up", "-d", *INFRA_SERVICES], env, target)
        if code != 0:
            raise RuntimeError(f"docker compose up a échoué (code {code})")
        deadline = time.time() + 180
        while time.time() < deadline:
            ready = True
            for name, wanted in (("mp-namenode", "healthy"), ("mp-datanode", "healthy")):
                out = subprocess.run(
                    ["docker", "inspect", "-f", "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}", name],
                    capture_output=True, text=True, env=env,
                )
                if out.stdout.strip() != wanted:
                    ready = False
                    break
            if ready:
                hbase = subprocess.run(
                    ["docker", "exec", "mp-hbase", "bash", "-c", "</dev/tcp/127.0.0.1/9090"],
                    capture_output=True, text=True, env=env,
                )
                if hbase.returncode == 0:
                    break
            time.sleep(3)
        else:
            raise RuntimeError("infrastructure non prête après 180 s (namenode/datanode/hbase)")

        for image, dockerfile in JOB_IMAGES:
            check = subprocess.run(
                ["docker", "image", "inspect", image],
                capture_output=True, text=True, env=env,
            )
            if check.returncode != 0:
                self._append(target, f"[infra] construction de l'image {image}…")
                build = self._stream(
                    ["docker", "build", "-t", image, "-f", str(repo_root() / dockerfile), str(repo_root())],
                    env, target,
                )
                if build != 0:
                    raise RuntimeError(f"échec de construction de l'image {image}")
        self._append(target, "[infra] infrastructure prête.")

    # -- exécution des tâches ----------------------------------------------
    def _execute_task(self, task_id: str, *, ensure_infra: bool = True) -> bool:
        task = registry.TASKS_BY_ID[task_id]
        state = self._state[task_id]
        started = time.time()
        state.update(
            {
                "status": "running",
                "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                "finished_at": None,
                "exit_code": None,
                "detail": "",
                "lines": [],
            }
        )
        self._current = task_id
        target: list[str] = []
        state["lines"] = target
        env = self._env(task.get("env"))
        ok = False
        try:
            self._append(target, f"$ {' '.join(task['command'])}")
            if ensure_infra:
                self._ensure_infra(env, target)
            code = self._stream(task["command"], env, target)
            state["exit_code"] = code
            ok = code == 0
            state["detail"] = "terminé" if ok else f"échec (code {code})"
        except Exception as exc:  # noqa: BLE001
            state["detail"] = str(exc)
            self._append(target, f"[erreur] {exc}")
        finally:
            state["duration"] = time.time() - started
            state["finished_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
            state["status"] = "success" if ok else "error"
        self._append(self._log, f"[{task_id}] {state['detail']} ({state['duration']:.1f} s)")
        return ok

    def start_task(self, task_id: str) -> bool:
        if task_id not in registry.TASKS_BY_ID:
            raise KeyError(task_id)
        with self._lock:
            if self._running:
                return False
            self._running = True
            self._mode = None
        thread = threading.Thread(
            target=self._task_thread, args=(task_id,), daemon=True, name=f"task-{task_id}"
        )
        thread.start()
        return True

    def _task_thread(self, task_id: str) -> None:
        try:
            self._execute_task(task_id)
        finally:
            with self._lock:
                self._running = False
                self._current = None
                self._mode = None

    def start_pipeline(self, mode: str = "sample") -> bool:
        mode = mode if mode in ("full", "upload") else "sample"
        with self._lock:
            if self._running:
                return False
            self._running = True
            self._mode = mode
        thread = threading.Thread(target=self._pipeline_thread, args=(mode,), daemon=True, name="pipeline")
        thread.start()
        return True

    def _pipeline_thread(self, mode: str) -> None:
        steps = registry.pipeline_steps(mode)
        self._log = [f"[pipeline:{mode}] démarrage — {len(steps)} étapes"]
        infra_done = False
        ok_all = True
        try:
            env = self._env()
            try:
                self._ensure_infra(env, self._log)
                infra_done = True
            except Exception as exc:  # noqa: BLE001
                self._append(self._log, f"[infra] ERREUR: {exc}")
                ok_all = False
            if infra_done:
                for step in steps:
                    self._append(self._log, f"[pipeline] → {step}")
                    if not self._execute_task(step, ensure_infra=False):
                        ok_all = False
                        break
        finally:
            self._append(self._log, "[pipeline] terminé avec succès" if ok_all else "[pipeline] échec")
            with self._lock:
                self._running = False
                self._current = None
                self._mode = None


runner = Runner()
