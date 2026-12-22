const Queue = require("bull");

// Lu depuis l'environnement (permet d'ajouter un mot de passe : redis://default:<mdp>@ussd-redis:6379).
// Valeur par défaut inchangée pour ne rien casser si la variable est absente.
const REDIS_URL = process.env.REDIS_URL || "redis://ussd-redis:6379";

const smsQueue = new Queue("sms-queue", REDIS_URL);

module.exports = smsQueue;
