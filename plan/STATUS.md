# STATUS

Run: run_438020aaedf8 (этап 07). Архив: run_8e7366dcb679 (05), run_af6138a06d4e (04), run_9a6f2bef2b61 (02–03).
Этап 06 зафиксирован локально с разрешения владельца: `8a0730a`. Подплан: plan/06-fixes.md, находки: plan/reviews/06-review.md.

## Очередь
Активный этап: 07. Первая волна зарегистрирована. Только OMP `openai-codex/gpt-6-luna` xhigh. Спецификации и task_id в plan/specs/.
Политика тестов: plan/TESTING.md (2026-11-05) — минимум тестов и прогонов; подключена к self-review.sh и merge.sh.
Ждут владельца также: Linux runtime-тесты на Omarchy, ручной smoke меню/виджета, проверка по docs/power-loss-check.md.

## Реализация
Следующий свободный слот: 07-07A, spec `cd3f0a2`. До 07-06 не включать восстановление в демоне: требуется общий резерв свободного места с загрузками.
07 «Сохранность данных и запись на SSD» — [план утверждён](07-data-safety.md). Хранить удалённые и заменённые версии; подтверждать массовые изменения на обеих сторонах. 07-04 интегрировать после 07-03. Перед 07-02 принять 07-01 и проект 07-06D.
Активные: 07-02 ctx_93a47bdd0933; 07-06C ctx_a7fbd8f75e57; 07-08C ctx_80bc7612c4fb; 07-09 ctx_08834ffb66ec; 07-10 ctx_c33dfad0e64b.
07-02A `3cc147e` и 07-08B `86747ff` приняты, release и удаление worktree выполнены. `8862b5d` проверяет коллизии до записи подтверждения и учитывает соседнее имя другого регистра. `go test -race -count=1 -run 'History|Mass|RootState|Confirm|Ignore|Orphan|ScanIncremental|WatchTree' ./internal/folder` зелёный. От этой базы запущены 07-02 и 07-08C. Для 07-06C разрешён узкий переход deleting → protected-conflict без снимка после подтверждённого удаления снимка и поздней правки оригинала (msg_405eb49f0465).
07-06B `55b7eec` принят с `f5102d5` (Exec по 0100). `go test -race -count=1 -run 'History|Clone' ./internal/folder` зелёный, release и удаление worktree выполнены. 07-06C — безопасная очистка; прежде чем подключать её к демону, принять транзакции 07-02.
07-02B/02BF `9fbd0e4` и 07-08A `d7651e8` интегрированы, совместный `go test -race -count=1 -run 'History|MassChange|MassDigest|MassClass|Clone' ./internal/folder` зелёный, release и удаление worktree выполнены. UI стартовали от `b43bb12` по plan/specs/07-control-contract.md; интеграция после backend, Go tray отдельно.
07-08D `962ad7b` принят с поправками владельца: 5 с / 2 мин, отдельный mass-change.json без миграции, повторное решение об остатке после сбоя. 07-06A `e9d2443` и 07-02C `85d93b4` интегрированы; `dc973dd` согласует наносекунды и нулевое поколение. Профильный `go test -race` history прошёл. Все три worktree удалены после release. 07-02B возвращён: неизвестный inode не удалять, Exec сверять по 0100.
07-06D `f330810` принят с поправками владельца `96a8b50`, воркер освобождён, worktree удалён. Четыре части истории стартовали от `96a8b50`. После проверки 07-02A/B/C объединить в 07-02; 07-06A подключать к реальным загрузкам в 07-06. Не выпускать разрозненные части.
Приняты 07-03 `af8f82d` с исправлениями `223aaf4` (имя из LAN, повтор Unpair по конкретному ID), 07-04 `fb51458` и 07-11A `9104c70`. Интегрированы локально, worktree и ветки удалены. Совместные профильные проверки `-race` app/folder прошли. TestPerfWriteWorkloads: при SHAREDIR_PERF=1 прошли получение, дельта и переименование; без флага штатный пропуск. Это пока не замер физических записей. Далее 07-02 по принятому дизайну 07-06D.
07-01 и 07-05: отчёты Orca failed из-за отсутствия Git identity. Координатор проверил и зафиксировал патчи в дочерних ветках (`d27b7f2`, `3fb4151`), интегрировал в локальную main. Совместная проверка `go test -race -count=1 -run 'GroupCommit|GroupRecovery|GroupCrash|Cleanup|Prune|ControlAppend|ApplyGroup|Watch|RelativeWatchEventScopesRootAndOutsidePaths' ./internal/folder` прошла. Linux только кросс-компиляция. Оба dispatch released, worktree и ветки удалены.
На время Run локально заданы ранее отсутствовавшие user.name и user.email по `git var GIT_COMMITTER_IDENT`; при завершении убрать только эти временные значения, если не изменены. Принимать по сообщениям Orca, без polling. Не публиковать базу 06 без разрешения.

## Восстановление после обрыва
1. Прочитай этот файл и `plan/PLAN.md`.
2. `orca orchestration run-list --json` → `orca orchestration run-use --id <run_id>`.
3. `orca orchestration task-list --json` и `orca orchestration worker-list --run <run_id> --json`.
4. Потерянная почта: `orca orchestration inbox --terminal run:<run_id> --limit 50 --full`.
5. По каждому активному воркеру проверь коммиты в его ветке, затем продолжай с шага 4 «Порядка работы» в `CLAUDE.md`.
