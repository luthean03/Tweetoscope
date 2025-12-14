# Tweetoscope25_GROUP-4_BONNECAZE_GOURIOU_PONTES 🐥

---
##  🏁 Description
Tweetoscope est un outil d'analyse de hashtags et de tweets en temps réel. Il permet de filtrer, agréger et visualiser des statistiques sur Twitter.

---
## ⭐️ Fonctionnalités
- Collecte de tweets via l'API Twitter
- Filtrage par hashtags et mots-clés
- Statistiques et visualisation des hashtags populaires

---
## 📝 Rapports et Analyses

### Rapport PDF
Le rapport PDF du projet est disponible ici :
[👉 Télécharger le rapport (PDF)](https://tweetoscope25-group-4-bonnecaze-gouriou-pontes-a1e0d3.pages-student.centralesupelec.fr/report.pdf)

### Analyse SonarCloud
La page SonarCloud détaillant la qualité de code du projet est disponible ici :
[👉 Rapport SonarCloud](https://sonarcloud.io/dashboard?id=centralesupelec_tweetscope&branch=main)

### Rapport Jacoco
Le rapport Jacoco des tests unitaires est disponible ici :
[👉 Rapport Jacoco](https://tweetoscope25-group-4-bonnecaze-gouriou-pontes-a1e0d3.pages-student.centralesupelec.fr)

---
## 🎬 Videos de présentation & démonstration 
Les vidéos de démonstration sont disponibles ici :
[👉 Videos google drive](https://drive.google.com/drive/folders/1UA6bmU10Y4yLZmxyMZvBhZw6Vp1Fkm3V?usp=drive_link)  
Dans ce drive google vous retrouverez les vidéos suivantes : 
- `1) Test local & présentation des services.mp4`: Présentation des services/containeurs et démonstration vidéo de docker compose en local. 
- `2) Test local avec authentification.mp4`: Tutoriel du fichier d'authentification pour docker compose en local.
- `3) Test Kubernetes.mp4`: Démonstration du fonctionnement des pods/noeuds de chaque service sur kubernetes.
- `4) CI-CD.mp4`: Présentation et démonstration du fonctionnement de la pipeline CI/CD.

---
## 🛠️ Installation
1. **Cloner le dépôt** :
   - Avec HTTPS : 
   ```bash
   git clone https://gitlab-student.centralesupelec.fr/lucas.pontes/tweetoscope25_group-4_bonnecaze_gouriou_pontes.git
   ```
   - Avec SSH : 
   ```bash 
    git clone git@gitlab-student.centralesupelec.fr:lucas.pontes/tweetoscope25_group-4_bonnecaze_gouriou_pontes.git
   ```
2. **Installer application docker**
3. **Kubernetes (cluster CentraleSupélec)**
   - Avoir accès au cluster Kubernetes de l’école.  
   - Utiliser le namespace :
     ```bash
     alias kns='kubectl -n student05-ns'
     ```
   - Les manifests Kubernetes du projet se trouvent dans le dossier `k8s/` (cf. plus bas).

---
## 🕹️ Utilisation
1. **Pour lancer le projet sur des conteneurs docker en local :**  
   ⚠️ Attention : Le dépôt étant en privé il est nécessaire de run "connect-registry.sh" pour s'authentifier
et télécharger les images des services stocker sur le dépôt.
   - Éxécuter "connect-registry.sh" pour authentification :
       ```bash 
      ./connect-registry.sh
       ```
   - Démarrage de tous les services/conteneurs :
       ```bash
       docker compose up --build -d
       ```
   - Ouverture du tableau de comptage des hashtags (attendre 2-3 minutes et recharger page web): http://localhost:8080
   - Suppression des conteneurs/services : 
       ```bash
       docker compose down
       ```
   - Suppression des conteneurs/services et volumes (historique de comptage des #)
       ```bash
       docker compose down -v
       ```
2. **Pour lancer le projet sur cluster avec kubernetes :**  
   ⚠️ Attention : Le dépôt étant en privé il est nécessaire de run "registry-secret.yaml" pour s'authentifier
   et télécharger les images des services stocker sur le dépôt.
   1. **Déployer les ressources Kubernetes**  
      Depuis la racine du repo :
      ```bash
      # avec l’alias utilisé dans le projet
      alias kns='kubectl -n student05-ns'
      
      # Création du secret dans Kubernetes pour authentification
      kns apply -f registry-secret.yaml
      
      # création / mise à jour de tous les objets (Services, Deployments, Job…)
      kns apply -f k8s/tweetoscope.yaml
      ```

   2. **Vérifier que tous les pods sont démarrés**
      ```bash
      kns get pods
      ```
      On attend que tous les pods soient en `Running`, par exemple :
      - `zookeeper-...        1/1   Running`
      - `kafka-...            1/1   Running`
      - `tweets-producer-...  1/1   Running`
      - `tweets-filter-...    1/1   Running`
      - `hashtag-extractor-... 1/1 Running`
      - `hashtag-counter-...  1/1   Running`
      - `web-visualizer-...   1/1   Running`
      - `kafka-topics-init-...` en `Completed` (Job d’initialisation des topics Kafka)

   3. **Accéder à l’interface web de visualisation**  
      Le service `web-visualizer` est exposé en `NodePort` sur le port `30080`.  
      Deux options :
      - via l’IP d’un nœud du cluster :
        ```text
        http://<IP_DU_NODE>:30080
        ```
      - ou via un port-forward :
        ```bash
        kns port-forward deploy/web-visualizer 8080:8080
        # puis dans un navigateur :
        # http://localhost:8080
        ```

   4. **Arrêter / nettoyer le déploiement**
      ```bash
      kns delete -f k8s/tweetoscope.yaml
      ```

---
## 🏛️ Structure du projet
- `src/main/`: code source Java.
- `src/test/`: test unitaires.
- `target/`: build du projet.
- `TestBases`: données de simulation de tweets pour tests.
- `.gitlab-ci.yml`: jobs de la pipeline CI/CD.
- `connect-registry.sh` : script d'authentification pour pull les images du dépôt privé (utilisé pour docker compose).
- `docker-compose.build-jar.yml`: fichier docker pour build le .jar du projet.
- `docker-compose.yml`: fichier docker pour créer les conteneurs/services en local.
- `pom.xml`: fichier de configuration Maven.
- `report.tex`: rapport du projet au format latex.
- `k8s/tweetoscope.yaml`: manifeste Kubernetes contenant les Services, Deployments et le Job
  d’initialisation des topics Kafka pour déployer l’application sur le cluster.
- `k8s/registry-secret.yaml`: fichier secret des authentifications passées à kubernetes pour pull les images du dépôt privé.

---
## ✅ CI/CD
- Compilation du projet Java
- Exécution des tests unitaires
- Génération automatique du rapport PDF via LaTeX
- Déploiement GitLab Pages pour le rapport PDF et le rapport jacoco
- Analyse de la qualté du code avec SonarCloud
- Build du .jar du projet
- Déploiement des images docker de chaque service sur le dépôt

---
## 🙋‍♂️ Auteurs
- Lucas Pontes
- Louis Bonnecaze
- Erwan Gouriou

---