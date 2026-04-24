package code.operator;

public class OperatorNotFoundException extends RuntimeException {
    public OperatorNotFoundException(String operatorId) {
        super("Operator not found: " + operatorId);
    }
}
