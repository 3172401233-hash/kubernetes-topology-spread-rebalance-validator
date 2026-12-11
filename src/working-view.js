import { cloneNode, clonePod, makeReservation, nodeKeyOf } from './model.js';
import { View } from './view.js';

export class WorkingView {
  constructor(view) {
    this.nodes = view.nodes.map(cloneNode);
    this.pods = view.pods.map(clonePod);
    this.reservations = view.reservations.map((reservation) => ({ ...reservation, resources: { ...reservation.resources } }));
    this.epoch = view.epoch;
    this.baseVersion = view.version;
  }

  pod(podUid) {
    return this.pods.find((candidate) => candidate.uid === podUid);
  }

  nodeByUid(uid) {
    return this.nodes.find((candidate) => candidate.uid === uid && candidate.state !== 'tombstone');
  }

  nodeByKey(key) {
    return this.nodes.find((candidate) => nodeKeyOf(candidate) === key && candidate.state !== 'tombstone');
  }

  podsOf(owner) {
    return this.pods.filter((pod) => pod.owner === owner);
  }

  reservationsOf(podUid) {
    return this.reservations.filter(
      (reservation) => reservation.state === 'held' && reservation.podUid === podUid,
    );
  }

  holdReservation({ planId, pod, nodeKey, resources }) {
    const reservation = makeReservation({
      epoch: this.epoch,
      planId,
      podUid: pod.uid,
      owner: pod.owner,
      nodeKey,
      resources,
    });
    this.reservations.push(reservation);
    return reservation;
  }

  releaseReservation(reservationId) {
    const reservation = this.reservations.find((candidate) => candidate.id === reservationId);
    if (reservation) {
      reservation.state = 'released';
    }
  }

  releaseForPod(podUid) {
    for (const reservation of this.reservations) {
      if (reservation.podUid === podUid && reservation.state === 'held') {
        reservation.state = 'released';
      }
    }
  }

  toView({ committedAt, version }) {
    return new View({
      version,
      epoch: this.epoch,
      nodes: this.nodes.map(cloneNode),
      pods: this.pods.map(clonePod),
      reservations: this.reservations.map((reservation) => ({
        ...reservation,
        resources: { ...reservation.resources },
      })),
      committedAt,
    });
  }
}
