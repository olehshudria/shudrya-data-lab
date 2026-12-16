# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "0f0c95c7-8f91-48f4-bbb7-7f6ab675e6a0",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "a20f7e46-0b2f-4b83-b3da-6989857cc662",
# META       "known_lakehouses": [
# META         {
# META           "id": "0f0c95c7-8f91-48f4-bbb7-7f6ab675e6a0"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # cleanup_bronze_backups
# Copy activity з дією Overwrite залишає одноразові копії таблиць `<таблиця>_backup_<guid>`. Історію змін і так зберігає Delta (`DESCRIBE HISTORY`), тому копії видаляються після кожного завантаження Bronze.
# Спочатку запуск з `DRY_RUN = True` — лише список; видалення — з `False`.

# CELL ********************

import re

DRY_RUN = False
pattern = re.compile(r"^.+_backup_[0-9a-f]{8}(_[0-9a-f]{4}){3}_[0-9a-f]{12}$")

names = [r.tableName for r in spark.sql("SHOW TABLES IN lh_bronze.shop").collect()]
backups = [n for n in names if pattern.match(n)]

print(f"Таблиць у схемі: {len(names)}, з них бекапів: {len(backups)}")
for n in backups:
    if DRY_RUN:
        print("буде видалено:", n)
    else:
        spark.sql(f"drop table if exists lh_bronze.shop.`{n}`")
print("Готово" if not DRY_RUN else "Перевірка без видалення")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
