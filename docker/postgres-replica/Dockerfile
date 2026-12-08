FROM postgres:16-bookworm

# 自定义备库入口：首次启动时用 pg_basebackup 从主库做物理基础备份，
# 写入 standby.signal / primary_conninfo / primary_slot_name，然后交给官方入口启动。
COPY replica-entrypoint.sh /usr/local/bin/replica-entrypoint.sh
RUN chmod +x /usr/local/bin/replica-entrypoint.sh

ENTRYPOINT ["/usr/local/bin/replica-entrypoint.sh"]
CMD ["postgres"]
