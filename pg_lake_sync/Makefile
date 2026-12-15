EXTENSION = pg_lake_sync
MODULE_big = pg_lake_sync
DATA = pg_lake_sync--1.0.sql pg_lake_sync--1.0--1.1.sql pg_lake_sync--1.1--1.2.sql \
       pg_lake_sync--1.2--1.3.sql pg_lake_sync--1.3--1.4.sql pg_lake_sync--1.4--1.5.sql \
       pg_lake_sync--1.5--1.6.sql \
       pg_lake_sync--1.6--1.7.sql \
       pg_lake_sync--1.7--1.8.sql \
       pg_lake_sync--1.8--1.9.sql \
       pg_lake_sync--1.9--1.10.sql \
       pg_lake_sync--1.10--1.11.sql
SOURCES := $(wildcard src/*.c)
OBJS := $(patsubst %.c,%.o,$(sort $(SOURCES)))
PGFILEDESC = "pg_lake_sync - heap to Iceberg mirror sync"

# pg_extension_base / pg_lake_engine headers are expected next to this directory:
#   <root>/pg_lake_sync
#   <root>/pg_lake/pg_extension_base/include ...
PG_LAKE_DIR ?= ../pg_lake
PG_CPPFLAGS = -Iinclude -I$(PG_LAKE_DIR)/pg_extension_base/include \
              -I$(PG_LAKE_DIR)/pg_lake_engine/include \
              -I$(PG_LAKE_DIR)/pg_lake_table/include \
              -I$(PG_LAKE_DIR)/pg_lake_iceberg/include \
              -I$(shell $(PG_CONFIG) --includedir)
# libpq: the task worker connects back to its own database (src/task.c)
SHLIB_LINK += -L$(shell $(PG_CONFIG) --pkglibdir) -l:pg_lake_engine.so \
              -Wl,-rpath,$(shell $(PG_CONFIG) --pkglibdir) \
              -L$(shell $(PG_CONFIG) --libdir) -lpq \
              -Wl,-rpath,$(shell $(PG_CONFIG) --libdir)

PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
