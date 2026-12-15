FROM rabbitmq:4.4
RUN rabbitmq-plugins enable --offline rabbitmq_consistent_hash_exchange
HEALTHCHECK --interval=3s --timeout=30s --retries=60 CMD rabbitmq-diagnostics -q check_port_connectivity || exit 1
