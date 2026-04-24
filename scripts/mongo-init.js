// Initialize MongoDB Replica Set and seed test data
// Run via: mongosh --host mongo1:27017 /init/mongo-init.js

print("Initiating replica set...");
try {
    rs.initiate({
        _id: "rs0",
        members: [
            { _id: 0, host: "mongo1:27017" },
            { _id: 1, host: "mongo2:27017" },
            { _id: 2, host: "mongo3:27017" }
        ]
    });
} catch (e) {
    if (e.code === 23 || e.message.includes("already initialized")) {
        print("Replica set already initialized, skipping initiation.");
    } else {
        throw e;
    }
}

// Wait for primary election
print("Waiting for primary...");
let attempts = 0;
while (attempts < 30) {
    try {
        const status = rs.status();
        const primary = status.members.find(m => m.stateStr === "PRIMARY");
        if (primary) {
            print("Primary elected: " + primary.name);
            break;
        }
    } catch (e) {}
    sleep(2000);
    attempts++;
}

// Seed data — connect via replica set URI so writes go to whoever is currently primary
print("Seeding test data...");
const db = connect("mongodb://mongo1:27017,mongo2:27017,mongo3:27017/hsms?replicaSet=rs0");

// Homeowners
for (const [id, name] of [["homeowner-1", "Alice Smith"], ["homeowner-2", "Bob Jones"]]) {
    db.homeowners.updateOne(
        { _id: id },
        { $setOnInsert: { _id: id, homeownerId: id, name: name } },
        { upsert: true }
    );
}

// Registered hubs
db.hubs.updateOne(
    { _id: "hub-1" },
    { $setOnInsert: { _id: "hub-1", hubId: "hub-1", homeownerId: "homeowner-1" } },
    { upsert: true }
);
db.hubs.updateOne(
    { _id: "hub-2" },
    { $setOnInsert: { _id: "hub-2", hubId: "hub-2", homeownerId: "homeowner-2" } },
    { upsert: true }
);

// System status — ARMED by default
for (const id of ["homeowner-1", "homeowner-2"]) {
    db.system_statuses.updateOne(
        { _id: id },
        { $setOnInsert: { _id: id, homeownerId: id, armState: "ARMED", lastChanged: new Date() } },
        { upsert: true }
    );
}

// Operator states
for (const opId of ["operator-1", "operator-2"]) {
    db.operator_states.updateOne(
        { _id: opId },
        { $setOnInsert: { _id: opId, operatorId: opId, available: false, currentAlertId: null } },
        { upsert: true }
    );
}

print("Seed data inserted successfully.");
print("Test credentials: homeowner-1/hub-1, homeowner-2/hub-2, operator-1, operator-2");
