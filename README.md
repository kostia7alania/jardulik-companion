<div align="center">

<img src="internal/companion/web/icon.svg" width="56" height="56" alt="">

# Jardulik Companion

Независимый Telegram-помощник для Jardulik. Сохраняй анкеты, следи за изменениями и смотри совместимость в одном месте.

[![Go checks](https://github.com/kostia7alania/jardulik-companion/actions/workflows/ci.yml/badge.svg)](https://github.com/kostia7alania/jardulik-companion/actions/workflows/ci.yml)
[![Последний релиз](https://img.shields.io/github/v/release/kostia7alania/jardulik-companion)](https://github.com/kostia7alania/jardulik-companion/releases/latest)
[![Лицензия MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

**[📲 Открыть бота](https://t.me/dvachers_jardulik_bot?start=guide_connect) · [🎮 Посмотреть демо](https://kostia7alania.ru/jardulik-companion/#demo) · [🖥️ Установить у себя](docs/installation.md)**

<a href="https://kostia7alania.ru/jardulik-companion/#demo"><img src="docs/images/landing-preview.png" width="820" alt="Демо Jardulik Companion с вымышленными анкетами, историей и очередью"></a>

</div>

## ✨ Что внутри

| 📁 Архив | 🧩 Совместимость | 💾 Резервные копии |
| --- | --- | --- |
| Анкеты с фото, отдельные треды и история изменений | Результаты расчётов в тредах и каталоги по возрасту и совместимости | Зашифрованный архив с базой и медиа для переноса |

## 🚀 Быстрый старт

### 📲 Готовый сервис

1. [Открой бота](https://t.me/dvachers_jardulik_bot?start=guide_connect) и нажми **Запустить**.
2. Подключи свой аккаунт Jardulik по [короткой инструкции](https://kostia7alania.ru/jardulik-companion/guide.html).
3. Открой меню и выбери нужные функции.

### 🖥️ Свой сервер

1. Склонируй репозиторий и скопируй `.env.example` в `.env.local`.
2. Укажи токен своего Telegram-бота и создай ключи по [инструкции установки](docs/installation.md#чистая-установка).
3. Запусти `docker compose --profile live up --build -d` и открой своего бота.

[🐳 Установка с Docker](docs/installation.md#docker-compose) · [📥 Бинарники для Linux и macOS](https://github.com/kostia7alania/jardulik-companion/releases/latest)

🎮 Локальное демо открывается на [127.0.0.1:8787](http://127.0.0.1:8787) после `docker compose up --build`.

## ⚙️ Как устроен фоновый цикл

```mermaid
flowchart TD
    A["🔎 Поиск и проверка анкет"] --> B[("💾 SQLite · версии, курсоры и события")]
    B -->|"Снимок собран · непрерывный режим"| A
    R["🔔 Пуш или фоновая сверка взаимностей"] --> B
    B --> C["📦 Пачка для публикации"]
    B --> D["🧩 Расчёт совместимости"]
    D -.-> C
    C --> E["💬 Треды и каталоги в Telegram"]
    B -->|"События взаимности"| E
    B --> F["🔐 Архив для восстановления"]
```

В режиме фонового цикла бот сохраняет версии анкет, а постер публикует готовые пачки в Telegram. Расчёт совместимости можно включить отдельно. [Цикл сбора и публикации](docs/sync-cycles.md)

`SYNC_CYCLE_CONTINUOUS=true` запускает следующий обход после завершения поиска и проверки сохранённых анкет. Взаимности отслеживаются через пуши и фоновый опрос списка Jardulik. [Уведомления в тредах и каталоге](docs/collection-and-reaction-policy.md#-взаимности-в-тредах-и-каталоге)

**В проекте** · [📣 Публикация по готовности карточки](docs/sync-cycles.md#публикация-по-готовности) · [✍️ Пакетная подготовка черновиков](docs/multiuser-opening-generator.md)

## 📦 Перенос

**Зашифрованный архив → проверка SHA-256 → восстановление → переключение бота**

Храни `BACKUP_KEY` отдельно от архива. [Перенос и восстановление из Telegram](docs/installation.md#перенос-между-серверами)

## 🧭 Ссылки

| Раздел | Куда перейти |
| --- | --- |
| 👤 Работа с ботом | [Инструкция подключения](https://kostia7alania.ru/jardulik-companion/guide.html) · [Конфиденциальность](https://kostia7alania.ru/jardulik-companion/privacy.html) · [Условия](https://kostia7alania.ru/jardulik-companion/terms.html) |
| 🛠️ Разработка и сервер | [Swagger UI](https://kostia7alania.ru/jardulik-companion/swagger/) · [OpenAPI JSON](https://kostia7alania.ru/jardulik-companion/swagger/openapi.json) · [Службы и диагностика](docs/operations.md) |
| 💬 Обратная связь | [Сообщить об ошибке или предложить идею](https://github.com/kostia7alania/jardulik-companion/issues) |
