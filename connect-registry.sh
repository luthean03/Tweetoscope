#!/bin/bash


REGISTRY="gitlab-student.centralesupelec.fr:4567"
USER="gitlab+deploy-token-116"
TOKEN="gldt-ewRHAy-T7hqU7z-ia2R9"

echo "Connexion au registre privé..."
echo "$TOKEN" | docker login "$REGISTRY" -u "$USER" --password-stdin

if [ $? -eq 0 ]; then
    echo "✅ Connexion réussie ! Tu peux lancer docker-compose up."
else
    echo "❌ Échec de la connexion."
fi