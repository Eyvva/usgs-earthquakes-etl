# Подтверждения запуска

Получены на чистом стеке (`docker compose down -v && docker compose up -d --wait`) командой `scripts/demo.sh`, затем запусками 11–12 в режиме API. Дата прогона — 2026-12-04.

## Запуски

Каждый файл содержит: параметры (`run_id`, `conf`), итог запуска и состояния задач, а также состояние всех слоёв после запуска (`sql/checks/layers.sql`): пакеты STG, число строк и уникальность ключей, карантин, история SCD2, водяной знак.

| Файл | Что показывает |
| :--- | :--- |
| `01_initial_v1_2026-10-01.txt` | Первая загрузка |
| `02_increment_v1_2026-10-02.txt` | Второй пакет (инкремент) |
| `03_repeat_v1_2026-10-02.txt` | Повтор пакета 02 — изменений нет |
| `04_increment_v1_2026-10-03.txt` | Третий пакет |
| `05_quarantine_v1_2026-10-04.txt` | 2 записи в карантине, пакет загружен |
| `06_changes_v2_2026-10-02.txt` | Новый снимок суток 10-02: 3 обновления, 1 опоздавшая запись, 1 удаление, новые версии SCD2 |
| `07_repeat_v2_2026-10-02.txt` | Повтор снимка v2 — ни изменений, ни новых версий |
| `08_replay_old_v1_2026-10-02.txt` | Повтор устаревшего снимка v1 — ничего не откатывается |
| `09_dq_fail_duplicate_id.txt` | Дубль `event_id` → `check_stg_quality` failed |
| `10_dq_fail_reject_share.txt` | Карантин 10,7 % > 5 % → `dbt_build_quarantine` failed |
| `11_api_mode_2026-12-01.txt` | Режим API: ответ сохранён в `data/usgs/api_20261204T152523/` |
| `12_replay_saved_api_response.txt` | Повтор сохранённого ответа API как `file` + журнал всех запусков |

## Сводки

| Файл | Запрос |
| :--- | :--- |
| `summary_batch_runs.txt` | `sql/checks/batch_runs.sql` — что изменил каждый запуск |
| `summary_scd2_changes.txt` | `sql/checks/scd2_changes.sql` — версии событий, изменённых снимком v2 |
| `summary_dq_results.txt` | `sql/checks/dq_results.sql` — проверки STG по всем запускам |
| `summary_layers_final.txt` | `sql/checks/layers.sql` — итоговое состояние слоёв |

## Логи задач и скриншоты

- `task_logs/` — логи Airflow: все задачи первого запуска, dbt-задачи и `finalize_batch` запуска 06, `finalize_batch` повтора 07, упавшие задачи запусков 09 и 10.
- `screenshots/` — Graph успешного запуска 06 и упавших 09, 10; Grid всех запусков; лог `dbt_build_history`.
