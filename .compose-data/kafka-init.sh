set -e

BROKERS="kafka-1:9094,kafka-2:9094,kafka-3:9094"

echo 'Ожидаем готовность кафки';
cub kafka-ready -b $BROKERS 3 120

for TOPIC in messages filtered_messages blocked_users blocked_users-group-table; do
  echo "Создаем топик $TOPIC";
  kafka-topics --create \
    --if-not-exists \
    --topic "$TOPIC" \
    --bootstrap-server $BROKERS \
    --partitions 3 \
    --replication-factor 2 \
    --config min.insync.replicas=2
done

for TOPIC in blocked_words blocked_words-group-table; do
  echo "Создаем топик $TOPIC";
  kafka-topics --create \
    --if-not-exists \
    --topic "$TOPIC" \
    --bootstrap-server $BROKERS \
    --partitions 1 \
    --replication-factor 2 \
    --config min.insync.replicas=2
done

echo 'Заполняем топик blocked_words';
kafka-console-producer --broker-list $BROKERS \
  --topic blocked_words \
  --property "parse.key=true" \
  --property "key.separator=:" <<EOF
all:{"Word":"кверти","Action": 0}
all:{"Word":"méiguānxi","Action": 0}
all:{"Word":"没关系","Action": 0}
all:{"Word":"йцукен","Action": 0}
all:{"Word":"qwrty","Action": 0}
EOF

echo 'Заполняем топик blocked_users';
kafka-console-producer --broker-list $BROKERS \
  --topic blocked_users \
  --property "parse.key=true" \
  --property "key.separator=:" <<EOF
ира:{"User": "ира","UserToBlock": "катя123","Action": 0}
витя:{"User": "витя","UserToBlock": "катя123","Action": 0}
витя:{"User": "витя","UserToBlock": "ира","Action": 0}
игорь:{"User": "игорь","UserToBlock": "катя123","Action": 0}
катя123:{"User": "катя123","UserToBlock": "катя","Action": 0}
EOF

echo 'Заполняем топик messages';
kafka-console-producer --broker-list $BROKERS \
  --topic messages \
  --property "parse.key=true" \
  --property "key.separator=:" <<EOF
testkey:{"user_id": "катя123","recipient_id": "ира","message": "ничего страшного 没关系 йцукен привет!!","timestamp": "2025-10-12T19:32:26.833480055Z"}
testkey:{"user_id": "ира","recipient_id": "вася","message": "ничего страшного 没关系 йцукен привет!!","timestamp": "2025-10-12T19:33:26.833480055Z"}
testkey:{"user_id": "вася","recipient_id": "катя","message": "ничего страшного 没关系 йцукен привет!!","timestamp": "2025-10-12T19:34:26.833480055Z"}
testkey:{"user_id": "катя123","recipient_id": "вася","message": "ничего страшного 没关系 йцукен привет!!","timestamp": "2025-10-12T19:35:26.833480055Z"}
testkey:{"user_id": "катя123","recipient_id": "катя123","message": "ничего страшного 没关系 йцукен привет!!","timestamp": "2025-10-12T19:36:26.833480055Z"}
testkey:{"user_id": "игорь","recipient_id": "ира","message": "ничего страшного 没关系 йцукен привет!!","timestamp": "2025-10-12T19:37:26.833480055Z"}
testkey:{"user_id": "катя123","recipient_id": "ира","message": "ничего страшного 没关系 йцукен привет!!","timestamp": "2025-10-12T19:38:26.833480055Z"}
testkey:{"user_id": "катя123","recipient_id": "ира","message": "ничего страшного 没关系 йцукен привет!!","timestamp": "2025-10-12T19:39:26.833480055Z"}
testkey:{"user_id": "катя123","recipient_id": "ира","message": "ничего страшного 没关系 йцукен привет!!","timestamp": "2025-10-12T19:40:26.833480055Z"}
testkey:{"user_id": "катя123","recipient_id": "ира","message": "ничего страшного 没关系 йцукен привет!!","timestamp": "2025-10-12T19:41:26.833480055Z"}
EOF
