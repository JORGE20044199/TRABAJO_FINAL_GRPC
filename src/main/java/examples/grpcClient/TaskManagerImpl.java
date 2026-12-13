package example.grpcclient;

import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import service.AddTaskReq;
import service.AddTaskRes;
import service.CompleteTaskReq;
import service.CompleteTaskRes;
import service.ListTasksReq;
import service.ListTasksRes;
import service.Task;
import service.TaskFilter;
import service.TaskManagerGrpc;
import service.TaskPriority;

class TaskManagerImpl extends TaskManagerGrpc.TaskManagerImplBase {

    private final ConcurrentHashMap<String, List<Task>> tasksByOwner = new ConcurrentHashMap<>();
    private final AtomicInteger nextId = new AtomicInteger(1);

    private static boolean blank(String s) {
        return s == null || s.trim().isEmpty();
    }

    @Override
    public void addTask(AddTaskReq req, StreamObserver<AddTaskRes> responseObserver) {
        AddTaskRes response;
        try {
            System.out.println("TaskManager addTask: owner=" + req.getOwner() + " title=" + req.getTitle()
                    + " priority=" + req.getPriority());
            if (blank(req.getOwner())) {
                response = AddTaskRes.newBuilder().setIsSuccess(false)
                        .setError("Owner must not be empty").build();
            } else if (blank(req.getTitle())) {
                response = AddTaskRes.newBuilder().setIsSuccess(false)
                        .setError("Task title must not be empty").build();
            } else if (req.getPriority() == TaskPriority.UNRECOGNIZED) {
                response = AddTaskRes.newBuilder().setIsSuccess(false)
                        .setError("Invalid priority").build();
            } else {
                String owner = req.getOwner().trim();
                Task task = Task.newBuilder()
                        .setId(nextId.getAndIncrement())
                        .setOwner(owner)
                        .setTitle(req.getTitle().trim())
                        .setPriority(req.getPriority())
                        .setDone(false)
                        .build();
                List<Task> list = tasksByOwner.computeIfAbsent(owner, k -> new ArrayList<>());
                synchronized (list) {
                    list.add(task);
                }
                response = AddTaskRes.newBuilder().setIsSuccess(true).setTask(task).build();
            }
        } catch (Exception e) {
            response = AddTaskRes.newBuilder().setIsSuccess(false)
                    .setError("Internal server error: " + e.getMessage()).build();
        }
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void listTasks(ListTasksReq req, StreamObserver<ListTasksRes> responseObserver) {
        ListTasksRes response;
        try {
            System.out.println("TaskManager listTasks: owner=" + req.getOwner() + " filter=" + req.getFilter());
            if (blank(req.getOwner())) {
                response = ListTasksRes.newBuilder().setIsSuccess(false)
                        .setError("Owner must not be empty").build();
            } else if (req.getFilter() == TaskFilter.UNRECOGNIZED) {
                response = ListTasksRes.newBuilder().setIsSuccess(false)
                        .setError("Invalid filter").build();
            } else {
                String owner = req.getOwner().trim();
                TaskFilter filter = req.getFilter();
                ListTasksRes.Builder builder = ListTasksRes.newBuilder().setIsSuccess(true);
                List<Task> list = tasksByOwner.get(owner);
                int pending = 0;
                if (list != null) {
                    synchronized (list) {
                        for (Task task : list) {
                            if (!task.getDone()) {
                                pending++;
                            }
                            boolean include = filter == TaskFilter.FILTER_ALL
                                    || (filter == TaskFilter.FILTER_PENDING && !task.getDone())
                                    || (filter == TaskFilter.FILTER_DONE && task.getDone());
                            if (include) {
                                builder.addTasks(task);
                            }
                        }
                    }
                }
                response = builder.setPendingCount(pending).build();
            }
        } catch (Exception e) {
            response = ListTasksRes.newBuilder().setIsSuccess(false)
                    .setError("Internal server error: " + e.getMessage()).build();
        }
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void completeTask(CompleteTaskReq req, StreamObserver<CompleteTaskRes> responseObserver) {
        CompleteTaskRes response;
        try {
            System.out.println("TaskManager completeTask: owner=" + req.getOwner() + " id=" + req.getId());
            if (blank(req.getOwner())) {
                response = CompleteTaskRes.newBuilder().setIsSuccess(false)
                        .setError("Owner must not be empty").build();
            } else {
                String owner = req.getOwner().trim();
                int id = req.getId();
                response = null;
                List<Task> list = tasksByOwner.get(owner);
                if (list != null) {
                    synchronized (list) {
                        for (int i = 0; i < list.size(); i++) {
                            Task task = list.get(i);
                            if (task.getId() == id) {
                                if (task.getDone()) {
                                    response = CompleteTaskRes.newBuilder().setIsSuccess(false)
                                            .setError("Task " + id + " ya completada").build();
                                } else {
                                    Task done = task.toBuilder().setDone(true).build();
                                    list.set(i, done);
                                    response = CompleteTaskRes.newBuilder().setIsSuccess(true)
                                            .setTask(done).build();
                                }
                                break;
                            }
                        }
                    }
                }
                if (response == null) {
                    response = CompleteTaskRes.newBuilder().setIsSuccess(false)
                            .setError("Task " + id + " no existe para el usuario '" + owner + "'").build();
                }
            }
        } catch (Exception e) {
            response = CompleteTaskRes.newBuilder().setIsSuccess(false)
                    .setError("Internal server error: " + e.getMessage()).build();
        }
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
