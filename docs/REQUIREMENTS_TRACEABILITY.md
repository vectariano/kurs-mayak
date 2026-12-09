# Согласование требований и матрица трассируемости (`kurs-mayak`)

Документ фиксирует разрешение противоречий и неоднозначностей спецификации, а также сопоставление всех **64 функциональных** (`F_*`) и **9 нефункциональных** (`NF_*`) требований с реализацией и проверяющими их автоматическими тестами.

## 1. Разрешённые противоречия и неоднозначности

| Пункт | Выявленная проблема | Согласованное решение |
| --- | --- | --- |
| `F_Rate_2–3` vs `F_Rate_4` | Скрытие базовой валюты на шаге выбора котируемой валюты делало невозможным выбор одинаковых валют через штатный интерфейс Telegram, из-за чего `F_Rate_4` не проверялось в пользовательском сценарии. | На шаге выбора котируемой валюты для фиатных пар отображаются все поддерживаемые валюты (`EUR`, `RUB`, `USD`). При выборе валюты, совпадающей с базовой, система отклоняет формирование пары (`F_Rate_3`), выводит сообщение `«Нельзя выбрать одинаковые валюты. Выберите другую валюту.»` (`F_Rate_4`) и сохраняет шаг выбора. |
| `F_Crypto_1` и `F_Crypto_16` | Кнопки содержали только `BTC` и `ETH` вместо `Bitcoin (BTC)` и `Ethereum (ETH)`. Сообщение `«Криптовалюта не поддерживается»` не срабатывало при текстовом запросе неизвестной криптовалюты на шаге выбора. | Кнопки переименованы в `Bitcoin (BTC)` и `Ethereum (ETH)`. На шаге выбора базовой криптовалюты добавлен обработчик ввода: при вводе неподдерживаемой криптовалюты (или нетекстового сообщения) выводится `«Криптовалюта не поддерживается»` с сохранением шага и клавиатуры (поддерживаемые коды/названия переводят к выбору валюты котировки). Защита callback-уровня (`b:DOGE`) сохранена. |
| `NF_Perf_2` vs `F_Common_2` | В `NF_Perf_2` упоминается открытие «настроек», тогда как `F_Common_2` определяет только 4 раздела: «Курс валют», «Криптовалюта», «Динамика», «Уведомления». | Согласовано, что «настройки» в `NF_Perf_2` обозначают экраны управления и настройки уведомлений (`m:alerts`, `a:view:<id>`, `a:off:<id>`, `a:on:<id>`), без добавления противоречащего `F_Common_2` раздела. |
| Десятичный разделитель и `F_Crypto_3` vs `F_Crypto_12` | В `telegram_rates.py` и `telegram_dynamics.py` использовалась точка `.`, а в конвертации, уведомлениях и `F_Crypto_14` — запятая `,`. Кроме того, цена единицы (`F_Crypto_3`) показывалась до 4 знаков, а стоимость (`F_Crypto_12`) — до 2 знаков. | Во всех пользовательских экранах бота унифицирован десятичный разделитель — запятая `,`. Разграничено: `F_Crypto_3` / `F_Rate_5` отображают курс единицы актива (до 4 знаков после запятой для сохранения точности малых кросс-курсов), а `F_Crypto_12` относится к итоговой рассчитанной стоимости в конвертации (2 знака, `ROUND_HALF_UP`). |
| `F_Rate_8` vs `F_Crypto_7` | В `F_Rate_8` указана конвертация «между выбранными валютами», при этом экран выбора направления есть только для криптовалют (`F_Crypto_7`). | Для фиатных пар конвертация выполняется в направлении выбранной пары (`base -> quote`), обратная конвертация доступна выбором обратной пары (`RUB/USD`). Для криптовалют (`F_Crypto_7`) предлагаются оба направления (`BTC в USD` и `USD в BTC`). |
| `F_Common_4`, `F_Rate_10`, `F_Crypto_8`, `F_Alert_5` | Нетекстовые сообщения при вводе суммы конвертации перехватывались заглушкой меню; при ошибке ввода порога уведомления терялись кнопки `«Назад»` и `«Главное меню»`. | Обработчики ввода суммы и порога принимают и нетекстовый ввод с выдачей `«Введите числовое значение»`; при ошибке ввода порога повторно выводятся кнопки `«Назад»` и `«Главное меню»`. |
| `NF_Avail_1`, `NF_Data_1`, `NF_Alert_1`, `NF_Sec_2` | В `bot.py` сбой БД в `OutboxDeliveryWorker` или в `CompositeWorker` мог остановить фоновые задачи; медленная история могла задерживать сбор live-котировок и проверку порогов; `CURRENCYAPI_KEY` требовался обязательно; в `docs/QA-03.md` `NF_Sec_2` был ошибочно приписан журналам. | Ошибки шагов в `OutboxDeliveryWorker` и `CompositeWorker` изолированы с безопасным логированием; `FiatHistorySyncWorker` вынесен в отдельную фоновую задачу в `bot.main`; `CURRENCYAPI_KEY` сделан опциональным; `NF_Sec_2` проверяется как запрет изменения и удаления чужих уведомлений через интерфейс бота. 30-дневная доступность (`NF_Avail_1`) контролируется через `/health/live`, `/health/ready`, `/metrics` и правила Prometheus за 30 дней. |

---

## 2. Матрица трассируемости функциональных требований (64 ФТ)

| ID | Реализация | Автоматическая проверка |
| --- | --- | --- |
| `F_Common_1` | `telegram_menu.py` (`reset_dialog`) | `tests/test_telegram_conversion.py::test_main_menu_and_unknown_command` |
| `F_Common_2` | `telegram_menu.py` (`SECTIONS`, `screen`) | `tests/test_telegram_conversion.py::test_main_menu_and_unknown_command` |
| `F_Common_3` | `telegram_menu.py` (`unknown_command`) | `tests/test_telegram_conversion.py::test_main_menu_and_unknown_command` |
| `F_Common_4` | `telegram_menu.py`, `telegram_pair_selection.py`, `telegram_conversion.py`, `telegram_dynamics.py`, `telegram_alerts.py` | `tests/test_pair_selection.py::test_back_moves_one_step_and_home_clears_the_selection`, `tests/test_telegram_conversion.py::test_home_clears_conversion_at_each_stage`, `tests/test_telegram_alerts.py::test_back_and_cancel_leave_no_draft_alert`, `tests/test_acceptance_verification.py::test_alert_threshold_errors_keep_navigation_and_handle_non_text` |
| `F_Common_5` | `telegram_pair_selection.py` (`PAIR_KIND_NAMES`, `selection_screen`) | `tests/test_pair_selection.py::test_every_section_selects_catalogue_pair` |
| `F_Common_6` | `telegram_pair_selection.py`, `telegram_alerts.py` | `tests/test_telegram_alerts.py::test_alert_is_active_and_can_be_reached_from_menu` |
| `F_Rate_1` | `telegram_pair_selection.py` (`BASE`), `infrastructure/db/catalog.py` | `tests/test_telegram_conversion.py::test_catalogue_shows_supported_bases_and_quotes` |
| `F_Rate_2` | `telegram_pair_selection.py` (`QUOTE`) | `tests/test_telegram_conversion.py::test_catalogue_shows_supported_bases_and_quotes` |
| `F_Rate_3` | `telegram_pair_selection.py` (`advance_selection`), `infrastructure/db/models.py` (`ck_pairs_distinct_assets`) | `tests/test_pair_selection.py::test_same_assets_are_rejected_and_selection_can_continue`, `tests/test_acceptance_verification.py::test_fiat_same_currency_button_triggers_error_in_ui` |
| `F_Rate_4` | `telegram_pair_selection.py` (`SAME_ASSETS`) | `tests/test_acceptance_verification.py::test_fiat_same_currency_button_triggers_error_in_ui` |
| `F_Rate_5` | `telegram_rates.py` (`format_rate_screen`, `format_rate_value`) | `tests/test_telegram_rates.py::test_pair_selection_shows_rate_timestamp_and_refresh_button` |
| `F_Rate_6` | `telegram_rates.py` (`format_rate_screen`) | `tests/test_telegram_rates.py::test_pair_selection_shows_rate_timestamp_and_refresh_button` |
| `F_Rate_7` | `telegram_rates.py` (`refresh_rate`), `market.py` (`refresh_current`) | `tests/test_telegram_rates.py::test_pair_selection_shows_rate_timestamp_and_refresh_button`, `tests/test_telegram_conversion.py::test_real_dispatcher_shows_quote_and_keeps_calculation_after_refresh` |
| `F_Rate_8` | `telegram_conversion.py`, `conversion.py` | `tests/test_telegram_conversion.py::test_conversion_from_menu_uses_existing_decimal_service` |
| `F_Rate_9` | `conversion.py` (`DecimalConversionService`), `telegram_conversion.py` (`_result_screen`) | `tests/test_telegram_conversion.py::test_conversion_from_menu_uses_existing_decimal_service` |
| `F_Rate_10` | `conversion.py` (`parse_amount`), `telegram_conversion.py` (`enter_amount`) | `tests/test_telegram_conversion.py::test_input_error_keeps_dialog_and_accepts_corrected_amount`, `tests/test_acceptance_verification.py::test_conversion_non_text_input_shows_numeric_error` |
| `F_Rate_11` | `conversion.py` (`parse_amount`) | `tests/test_telegram_conversion.py::test_input_error_keeps_dialog_and_accepts_corrected_amount` |
| `F_Rate_12` | `market.py` (`MarketRateService`), `telegram_rates.py` (`format_rate_error_screen`) | `tests/test_telegram_conversion.py::test_unavailable_rate_can_be_retried_from_quote_screen` |
| `F_Crypto_1` | `telegram_pair_selection.py` (`CRYPTO_NAMES`) | `tests/test_telegram_conversion.py::test_catalogue_shows_supported_bases_and_quotes`, `tests/test_acceptance_verification.py::test_crypto_labels_and_text_rejection_in_ui` |
| `F_Crypto_2` | `telegram_pair_selection.py` (`QUOTE`) | `tests/test_telegram_conversion.py::test_catalogue_shows_supported_bases_and_quotes` |
| `F_Crypto_3` | `telegram_rates.py` (`format_rate_screen`) | `tests/test_telegram_rates.py::test_pair_selection_shows_rate_timestamp_and_refresh_button` |
| `F_Crypto_4` | `telegram_rates.py` (`{base_code}/{quote_code}`) | `tests/test_telegram_rates.py::test_pair_selection_shows_rate_timestamp_and_refresh_button` |
| `F_Crypto_5` | `telegram_rates.py` (`Данные: ... UTC`) | `tests/test_telegram_rates.py::test_pair_selection_shows_rate_timestamp_and_refresh_button` |
| `F_Crypto_6` | `telegram_rates.py` (`refresh_rate`) | `tests/test_telegram_conversion.py::test_real_dispatcher_shows_quote_and_keeps_calculation_after_refresh` |
| `F_Crypto_7` | `telegram_conversion.py` (`DIRECTION`, `c:to_quote`, `c:to_base`) | `tests/test_telegram_conversion.py::test_crypto_has_explicit_bidirectional_choice_and_input_currency` |
| `F_Crypto_8` | `conversion.py` (`parse_amount`), `telegram_conversion.py` (`enter_amount`) | `tests/test_telegram_conversion.py::test_input_error_keeps_dialog_and_accepts_corrected_amount`, `tests/test_acceptance_verification.py::test_conversion_non_text_input_shows_numeric_error` |
| `F_Crypto_9` | `conversion.py` (`parse_amount`) | `tests/test_telegram_conversion.py::test_input_error_keeps_dialog_and_accepts_corrected_amount` |
| `F_Crypto_10` | `conversion.py` (`_validate_pair_amount`) | `tests/test_telegram_conversion.py::test_conversion_from_menu_uses_existing_decimal_service` |
| `F_Crypto_11` | `conversion.py` (`_validate_pair_amount`) | `tests/test_conversion.py::test_crypto_amount_precision_is_checked_before_getting_quote`, `tests/test_telegram_conversion.py::test_input_error_keeps_dialog_and_accepts_corrected_amount` |
| `F_Crypto_12` | `conversion.py` (`FIAT_UNIT`, `ROUND_HALF_UP`) | `tests/test_conversion.py::test_crypto_rounding_boundaries` |
| `F_Crypto_13` | `conversion.py` (`CRYPTO_UNIT`, `ROUND_HALF_UP`) | `tests/test_conversion.py::test_crypto_rounding_boundaries` |
| `F_Crypto_14` | `conversion.py` (`Менее 0,00000001 {code}`) | `tests/test_conversion.py::test_crypto_rounding_boundaries`, `tests/test_telegram_conversion.py::test_conversion_from_menu_uses_existing_decimal_service` |
| `F_Crypto_15` | `market.py` (`CRYPTO_UNAVAILABLE_MESSAGE`) | `tests/test_telegram_conversion.py::test_unavailable_rate_can_be_retried_from_quote_screen` |
| `F_Crypto_16` | `telegram_pair_selection.py` (`advance_selection`, `text_crypto_selection`) | `tests/test_telegram_conversion.py::test_unsupported_cryptocurrency_message`, `tests/test_acceptance_verification.py::test_crypto_labels_and_text_rejection_in_ui` |
| `F_Crypto_17` | `infrastructure/providers/market_fallbacks.py` (`_parse_rate`), `market.py` | `tests/test_rate_service.py::test_bitstamp_invalid_price_or_failure_is_reported_as_unavailable`, `tests/test_telegram_conversion.py::test_invalid_crypto_price_is_unavailable` |
| `F_Crypto_18` | `conversion.py` (`quote.price`, `Context(prec=precision)`) | `tests/test_conversion.py::test_conversion_retains_unrounded_amount`, `tests/test_conversion.py::test_crypto_rounding_boundaries` |
| `F_Dyn_1` | `telegram_pair_selection.py`, `telegram_dynamics.py` | `tests/test_pair_selection.py::test_dynamics_from_main_menu_to_result` |
| `F_Dyn_2` | `telegram_dynamics.py` (`PERIODS`), `dynamics.py` (`analyze`) | `tests/test_pair_selection.py::test_dynamics_from_main_menu_to_result`, `tests/test_dynamics.py::test_analyze_reads_the_requested_hourly_window` |
| `F_Dyn_3` | `dynamics.py`, `telegram_dynamics.py` | `tests/test_pair_selection.py::test_dynamics_from_main_menu_to_result`, `tests/test_telegram_dynamics.py::test_result_screen_matches_rub_eur_rounding_example` |
| `F_Dyn_4` | `dynamics.py`, `telegram_dynamics.py` | `tests/test_pair_selection.py::test_dynamics_from_main_menu_to_result`, `tests/test_telegram_dynamics.py::test_result_screen_matches_rub_eur_rounding_example` |
| `F_Dyn_5` | `dynamics.py` (`direction`), `telegram_dynamics.py` (`DIRECTIONS`) | `tests/test_pair_selection.py::test_dynamics_from_main_menu_to_result` |
| `F_Dyn_6` | `dynamics.py`, `telegram_dynamics.py` (`format_dynamics_minmax`) | `tests/test_pair_selection.py::test_dynamics_from_main_menu_to_result`, `tests/test_telegram_dynamics.py::test_format_dynamics_minmax_rules` |
| `F_Dyn_7` | `dynamics.py`, `telegram_dynamics.py` (`format_dynamics_minmax`) | `tests/test_pair_selection.py::test_dynamics_from_main_menu_to_result`, `tests/test_telegram_dynamics.py::test_format_dynamics_minmax_rules` |
| `F_Dyn_8` | `dynamics.py` (`HISTORY_INCOMPLETE`), `telegram_dynamics.py` | `tests/test_dynamics.py::test_dynamics_reports_incomplete_history`, `tests/test_pair_selection.py::test_dynamics_incomplete_history_allows_retry` |
| `F_Dyn_9` | `dynamics.py` (`period_start`, `period_end`), `telegram_dynamics.py` (`_format_time`) | `tests/test_pair_selection.py::test_dynamics_from_main_menu_to_result` |
| `F_Alert_1` | `alerts.py` (`create`), `telegram_alerts.py` | `tests/test_telegram_alerts.py::test_alert_is_active_and_can_be_reached_from_menu` |
| `F_Alert_2` | `telegram_pair_selection.py`, `telegram_alerts.py` | `tests/test_telegram_alerts.py::test_alert_is_active_and_can_be_reached_from_menu` |
| `F_Alert_3` | `telegram_alerts.py` (`a:ge`), `alert_evaluator.py` | `tests/test_telegram_alerts.py::test_alert_is_active_and_can_be_reached_from_menu`, `tests/test_alert_evaluator.py` |
| `F_Alert_4` | `telegram_alerts.py` (`a:le`), `alert_evaluator.py` | `tests/test_telegram_alerts.py::test_alert_is_active_and_can_be_reached_from_menu`, `tests/test_alert_evaluator.py` |
| `F_Alert_5` | `conversion.py` (`parse_amount`), `alerts.py`, `telegram_alerts.py` | `tests/test_telegram_alerts.py::test_alert_is_active_and_can_be_reached_from_menu`, `tests/test_acceptance_verification.py::test_alert_threshold_errors_keep_navigation_and_handle_non_text` |
| `F_Alert_6` | `alerts.py` (`NON_POSITIVE_VALUE`), `conversion.py` | `tests/test_alerts.py::test_invalid_alert_is_not_saved`, `tests/test_telegram_alerts.py::test_alert_is_active_and_can_be_reached_from_menu` |
| `F_Alert_7` | `contracts.py` (`active=True`), `telegram_alerts.py` | `tests/test_telegram_alerts.py::test_alert_is_active_and_can_be_reached_from_menu` |
| `F_Alert_8` | `alerts.py` (`list`), `telegram_alerts.py` (`LIST`) | `tests/test_telegram_alerts.py::test_alert_is_active_and_can_be_reached_from_menu` |
| `F_Alert_9` | `telegram_alerts.py` (`_management_screen`, `_description`, `_status`) | `tests/test_telegram_alerts.py::test_alert_is_active_and_can_be_reached_from_menu` |
| `F_Alert_10` | `alerts.py` (`set_active(..., False)`), `telegram_alerts.py` | `tests/test_telegram_alerts.py::test_only_owner_can_manage_an_alert_and_old_buttons_are_rejected` |
| `F_Alert_11` | `alerts.py` (`set_active(..., True)`), `telegram_alerts.py` | `tests/test_telegram_alerts.py::test_only_owner_can_manage_an_alert_and_old_buttons_are_rejected` |
| `F_Alert_12` | `alerts.py` (`delete`), `infrastructure/db/alert_repository.py`, `telegram_alerts.py` | `tests/test_telegram_alerts.py::test_only_owner_can_manage_an_alert_and_old_buttons_are_rejected` |
| `F_Alert_13` | `alert_evaluator.py` (`last_match is False and matches`) | `tests/test_alert_evaluator.py`, `tests/test_jobs.py::test_composite_pipeline_transitions_and_ignores_repeated_ticks` |
| `F_Alert_14` | `alert_evaluator.py` | `tests/test_alert_evaluator.py`, `tests/test_jobs.py::test_composite_pipeline_transitions_and_ignores_repeated_ticks` |
| `F_Alert_15` | `alert_evaluator.py` | `tests/test_alert_evaluator.py`, `tests/test_jobs.py::test_composite_pipeline_transitions_and_ignores_repeated_ticks` |
| `F_Alert_16` | `telegram_delivery.py` (`{base}/{quote}`) | `tests/test_telegram_delivery.py::test_alert_from_outbox_reaches_telegram_with_required_fields` |
| `F_Alert_17` | `telegram_delivery.py` (`Курс: ...`) | `tests/test_telegram_delivery.py::test_alert_from_outbox_reaches_telegram_with_required_fields` |
| `F_Alert_18` | `telegram_delivery.py` (`Условие: курс ...`) | `tests/test_telegram_delivery.py::test_alert_from_outbox_reaches_telegram_with_required_fields` |
| `F_Alert_19` | `telegram_delivery.py` (`Время срабатывания: ... UTC`) | `tests/test_telegram_delivery.py::test_alert_from_outbox_reaches_telegram_with_required_fields` |

---

## 3. Матрица трассируемости нефункциональных требований (9 НФТ)

| ID | Реализация | Способ проверки и тест |
| --- | --- | --- |
| `NF_Perf_1` | `bot.py`, `market.py`, `infrastructure/providers/market_fallbacks.py` | Нагрузочный стенд с PostgreSQL 18 и задержкой источника `<= 1 с`: `tests/test_qa04.py::test_nf_perf_1_rate_p95_with_provider_under_1s` (`p95 <= 3 с`). |
| `NF_Perf_2` | `bot.py`, `telegram_menu.py`, `telegram_alerts.py` | 50 параллельных пользователей (главное меню, список и согласованные настройки уведомлений): `tests/test_qa04.py::test_nf_perf_2_menu_list_and_settings_50_concurrent_users` (`p95 <= 1 с`). |
| `NF_Load_1` | `bot.py` (`DB_POOL_SIZE`, `DB_MAX_OVERFLOW`), `monitoring.py` (`mayak_internal_errors_total`) | 100 одновременных запросов через `asyncio.Barrier(100)`: `tests/test_qa04.py::test_nf_load_1_100_concurrent_requests_error_rate` (внутренние ошибки `<= 1%`). |
| `NF_Avail_1` | `monitoring.py` (`/health/live`, `/health/ready`, `/metrics`), `monitoring/alerts.yml`, `monitoring/prometheus.yml`, `bot.py`, `outbox_delivery.py` | Изоляция сбоев Telegram/провайдеров от `mayak_ready`, деградация/восстановление БД, расчёт метрики `mayak:availability:ratio_30d`, устойчивость фоновых циклов при сбоях: `tests/test_qa04.py::test_nf_avail_1_monthly_availability_measurement_and_isolation`, `tests/test_acceptance_verification.py::test_background_workers_survive_transient_errors`. |
| `NF_Data_1` | `contracts.py` (`Quote.is_fresh <= 300 с`), `market.py`, `jobs.py` (`QuoteCollector`), `monitored_adapters.py` | Проверка возраста live-котировок `<= 5 мин` и блокировка просроченных (`> 300 с`): `tests/test_qa04.py::test_nf_data_1_quote_age_within_5_minutes`. |
| `NF_Alert_1` | `jobs.py` (`AlertChecker`), `outbox_delivery.py` (`OutboxDeliveryWorker`, `1s`), `bot.py` (отдельный цикл истории) | Замер `first_attempt_at - detected_at <= 60 с` на реальной PostgreSQL и фоновом воркере: `tests/test_qa03.py::test_first_attempt_latency_is_measured_from_detection`, `tests/test_qa03.py::test_deadline_boundary_is_visible_in_operations_log`. |
| `NF_Sec_1` | `infrastructure/db/alert_repository.py` (`user_id` + `id`), `infrastructure/db/session_repository.py`, `alerts.py` | Изоляция списка и просмотра уведомлений между пользователями и чатами: `tests/test_qa03.py::test_two_users_cannot_read_change_or_delete_each_others_alerts`, `tests/test_qa03.py::test_real_dispatcher_rejects_foreign_callback_and_repeated_create`, `tests/test_telegram_alerts.py::test_only_owner_can_manage_an_alert_and_old_buttons_are_rejected`. |
| `NF_Sec_2` | `infrastructure/db/alert_repository.py`, `alerts.py`, `telegram_alerts.py` | Запрет включения/отключения и удаления чужих уведомлений через интерфейс бота и сервисы: `tests/test_qa03.py::test_two_users_cannot_read_change_or_delete_each_others_alerts`, `tests/test_qa03.py::test_real_dispatcher_rejects_foreign_callback_and_repeated_create`, `tests/test_telegram_alerts.py::test_only_owner_can_manage_an_alert_and_old_buttons_are_rejected`. |
| `NF_Reliab_1` | `infrastructure/db/models.py` (`alerts`, `notification_outbox`), `outbox_delivery.py` | Сохранение активных уведомлений и ожидающих событий при аварийном рестарте PostgreSQL и воркера: `tests/test_qa03.py::test_database_crash_preserves_active_state_and_pending_event`, `tests/test_qa03.py::test_worker_process_restart_preserves_retry_and_success_is_not_replayed`. |
